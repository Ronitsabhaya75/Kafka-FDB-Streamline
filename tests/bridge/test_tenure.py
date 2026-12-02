"""Per-tenure ``Bridge``: take, gate, drop, release, block, rebuild, progress."""

import logging
import threading
from collections.abc import Callable
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException

from fdb_kafka_bridge.bridge.pipeline import Bridge
from fdb_kafka_bridge.bridge.startup import StreamSpec
from fdb_kafka_bridge.bridge.tenure import TenureLostError, TenureOutcome
from fdb_kafka_bridge.cdc.checkpoint import (
    CheckpointCursor,
    CheckpointSinkMismatchError,
    CheckpointWriteError,
)
from fdb_kafka_bridge.cdc.errors import (
    CDCConsumerClosedError,
    CDCInvalidCursorError,
    CDCRetryableError,
    CDCTerminalError,
)
from fdb_kafka_bridge.cdc.lease import (
    BLOCKED_RECHECK_S,
    PROGRESS_DEADLINE_S,
    SELF_DROP_S,
    STOP_BUDGET_S,
    decode_owner,
)
from fdb_kafka_bridge.serialization.errors import SerializationError
from tests.bridge.fakes import (
    NAME,
    STREAM,
    FakeProducer,
    Harness,
    harness,
    owner,
    record,
)
from tests.checkpoints import peek_cursor


@pytest.fixture(autouse=True)
def _events(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="fdb_kafka_bridge.events")


def test_take_stream_then_release_on_shutdown(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    h = harness(monkeypatch)
    h.script.extend([[record(2)], h.shutdown()])

    outcome = h.bridge.run()

    assert outcome == TenureOutcome("released", "shutdown", failed=False)
    assert h.log == [
        "listener.start",
        "poll",
        "produce",
        "flush",
        "save",
        "ack",
        "poll",
        "cancel_pending",
        "cancel_pending",
        "producer.close",
        "listener.close",
    ]
    assert len(h.producers) == 1  # the spare
    assert h.listener_kwargs[0]["key_range"] is None
    assert h.listener_kwargs[0]["cursor"] is None
    assert peek_cursor(h.env.store, NAME) == CheckpointCursor(1, 11)
    record_ = decode_owner(owner(h))
    assert record_ is not None and record_.owner_id is None
    assert h.bridge.mutations_published == 2
    assert h.bridge.batches_acked == 1
    events = [e.split()[0] for e in h.events(caplog)]
    assert events == ["checks_done", "first_consume", "stream_released"]


def _trip(h: Harness, how: str) -> None:
    if how == "lost":
        h.bridge.signal_lost("lease_lost")
    else:
        h.clock.renewing = False
        h.clock.advance(SELF_DROP_S + 0.01)


def _hook_before(h: Harness, point: str, how: str) -> None:
    """Trip the tenure inside the call that precedes ``point``."""

    def trip() -> None:
        _trip(h, how)

    if point == "poll":
        h.script.extend([lambda: trip()])
    elif point == "produce":
        h.script.extend([lambda: (trip(), [record()])[1]])
    else:
        h.script.extend([[record()]])
        if point == "flush":
            h.producers[0].fail["produce"].append(trip)
        elif point == "save":
            h.producers[0].fail["flush"].append(trip)
        else:
            h.save_hooks.append(trip)


@pytest.mark.parametrize("how", ["lost", "self_drop"])
@pytest.mark.parametrize(
    ("point", "logged"), [("poll", 1), ("produce", 0), ("flush", 0), ("save", 0)]
)
def test_gate_stops_before_each_call(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    point: str,
    logged: int,
    how: str,
) -> None:
    h = harness(monkeypatch)
    before = owner(h)
    _hook_before(h, point, how)

    outcome = h.bridge.run()

    reason = "lease_lost" if how == "lost" else "self_drop"
    assert outcome == TenureOutcome("dropped", reason, failed=True)
    assert h.log.count(point) == logged
    assert "ack" not in h.log
    assert "purge" in h.log and "cancel_pending" in h.log
    assert h.producers[0].close_timeouts == [0]
    assert owner(h) == before  # never released
    assert f"stream_dropped stream=s reason={reason} epoch=1" in h.events(caplog)


@pytest.mark.parametrize("how", ["lost", "self_drop"])
def test_gate_stops_the_listeners_first_consume_retries(
    monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    h = harness(monkeypatch)
    before = owner(h)

    def poll_then_retry() -> None:
        # Stands in for the listener re-entering consume after a 2000.
        _trip(h, how)
        with pytest.raises(TenureLostError) as lost:
            h.listener_kwargs[-1]["before_consume"]()
        raised.append(True)
        raise lost.value

    raised: list[bool] = []
    h.script.extend([poll_then_retry])

    outcome = h.bridge.run()

    reason = "lease_lost" if how == "lost" else "self_drop"
    assert outcome == TenureOutcome("dropped", reason, failed=True)
    assert raised == [True]
    assert h.log.count("poll") == 1
    assert owner(h) == before


@pytest.mark.parametrize("how", ["lost", "self_drop"])
def test_gate_stops_before_ack(monkeypatch: pytest.MonkeyPatch, how: str) -> None:
    h = harness(monkeypatch)
    _hook_before(h, "ack", how)

    outcome = h.bridge.run()

    assert outcome.kind == "dropped"
    assert "save" in h.log and "ack" not in h.log


def test_claim_committed_past_its_self_drop_deadline_builds_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch, transactional=True)
    h.clock.renewing = False
    h.tenure.last_ok_start = h.clock.monotonic() - SELF_DROP_S - 0.01

    assert h.bridge.run() == TenureOutcome("dropped", "self_drop", failed=True)
    assert "init_transactions" not in h.log and "listener.start" not in h.log


def test_lost_during_listener_start_is_caught_after_build(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    h.start_errors.append(lambda: h.bridge.signal_lost("lease_lost"))

    assert h.bridge.run().reason == "lease_lost"
    assert "poll" not in h.log


def test_first_lost_reason_wins_and_release_is_then_ignored(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    h.bridge.signal_lost("self_drop")
    h.bridge.signal_lost("lease_lost")
    h.bridge.request_release("shutdown", h.clock.monotonic() + 15)

    assert h.bridge.run() == TenureOutcome("dropped", "self_drop", failed=True)
    assert "listener.start" not in h.log
    assert h.log[-1] == "producer.close"


def test_fenced_save_drops(monkeypatch: pytest.MonkeyPatch) -> None:
    h = harness(monkeypatch)
    h.script.append([record()])

    def steal() -> None:
        assert h.leases.release(h.tenure.lease)
        assert h.env.leases("pod-b").claim(NAME) is not None

    h.save_hooks.append(steal)

    assert h.bridge.run() == TenureOutcome("dropped", "fenced", failed=True)
    assert "ack" not in h.log
    assert peek_cursor(h.env.store, NAME) is None


def test_unreadable_owner_from_renew_ends_blocked_without_release(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    h = harness(monkeypatch)
    h.script.append(lambda: h.bridge.signal_lost("unreadable"))

    outcome = h.bridge.run()

    assert outcome == TenureOutcome("blocked", "unreadable_owner", failed=False)
    assert "stream_blocked stream=s reason=unreadable_owner epoch=1" in h.events(caplog)


def test_shutdown_mid_reply_finishes_through_save_then_closes_and_releases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    h.script.append([record()])
    h.producers[0].fail["flush"].append(h.shutdown())
    h.save_hooks.append(CheckpointWriteError("transient"))

    outcome = h.bridge.run()

    assert outcome == TenureOutcome("released", "shutdown", failed=False)
    tail = h.log[h.log.index("flush") :]
    assert tail == [
        "flush",
        "cancel_pending",
        "save",  # failed
        "cancel_pending",
        "save",  # retried by the release
        "ack",  # refused: the listener is stopping
        "producer.close",
        "listener.close",
    ]
    assert peek_cursor(h.env.store, NAME) == CheckpointCursor(1, 11)
    assert decode_owner(owner(h)).owner_id is None  # type: ignore[union-attr]


def test_refused_ack_after_the_release_save_does_not_back_off(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    h = harness(monkeypatch)
    h.script.append([record()])
    h.producers[0].fail["flush"].append(h.shutdown())
    h.save_hooks.append(CheckpointWriteError("transient"))

    assert h.bridge.run().reason == "shutdown"
    assert "Finishing the in-flight reply failed" not in caplog.text


def test_release_overrunning_its_budget_drops(monkeypatch: pytest.MonkeyPatch) -> None:
    h = harness(monkeypatch)
    before = owner(h)
    h.script.append(h.shutdown(budget=0))

    assert h.bridge.run() == TenureOutcome("dropped", "budget_overrun", failed=True)
    assert owner(h) == before


def test_lost_during_release_drops(monkeypatch: pytest.MonkeyPatch) -> None:
    h = harness(monkeypatch)
    h.script.append([record()])
    h.producers[0].fail["flush"].append(h.shutdown())
    h.save_hooks.append(lambda: h.bridge.signal_lost("lease_lost"))

    assert h.bridge.run() == TenureOutcome("dropped", "lease_lost", failed=True)
    assert "ack" not in h.log


def test_unreadable_owner_at_release_ends_blocked(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    h = harness(monkeypatch)

    def corrupt_then_shutdown() -> None:
        h.env.put(h.env.store.subspace.pack((NAME, "owner")), b"bad")
        h.shutdown()()

    h.script.append(corrupt_then_shutdown)

    assert h.bridge.run() == TenureOutcome("blocked", "unreadable_owner", failed=False)
    assert any("reason=unreadable_owner" in e for e in h.events(caplog))


def test_release_that_finds_another_owner_drops(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)

    def steal_then_shutdown() -> None:
        assert h.leases.release(h.tenure.lease)
        assert h.env.leases("pod-b").claim(NAME) is not None
        h.shutdown()()

    h.script.append(steal_then_shutdown)

    assert h.bridge.run() == TenureOutcome("dropped", "release_failed", failed=True)


def test_blocked_stream_holds_the_lease_rechecks_then_resumes(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    h = harness(monkeypatch, streams=[])
    lists = iter([[], []])
    h.streams = lambda: next(lists, [STREAM])
    seen: list[object] = []
    h.script.append(lambda: seen.append(h.bridge.blocked_reason))
    h.script.append(h.shutdown())
    start = h.clock.monotonic()

    outcome = h.bridge.run()

    assert outcome == TenureOutcome("released", "shutdown", failed=False)
    assert seen == [None]
    assert h.clock.monotonic() - start >= 2 * BLOCKED_RECHECK_S
    # Blocking closed the spare; the resume built a fresh producer.
    assert h.producers[0].close_timeouts and len(h.producers) == 2
    events = h.events(caplog)
    blocked = [e for e in events if e.startswith("stream_blocked")]
    assert len(blocked) == 2
    assert blocked[0].startswith(
        "stream_blocked stream=s reason=missing_stream epoch=1"
    )
    assert any(
        e.startswith("stream_unblocked stream=s epoch=1 blocked_ms=") for e in events
    )
    assert decode_owner(owner(h)).owner_id is None  # type: ignore[union-attr]


def test_blocked_reason_is_visible_while_blocked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch, streams=[])
    seen: list[object] = []

    def recheck() -> list[object]:
        seen.append(h.bridge.blocked_reason)
        h.bridge.request_release("shutdown", h.clock.monotonic() + 15)
        return []

    calls = iter([lambda: [], recheck])
    h.streams = lambda: next(calls)()

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)
    assert seen == ["missing_stream"]
    assert "listener.start" not in h.log


def test_blocked_stream_still_self_drops(monkeypatch: pytest.MonkeyPatch) -> None:
    h = harness(monkeypatch, streams=[])
    h.clock.renewing = False

    assert h.bridge.run() == TenureOutcome("dropped", "self_drop", failed=True)


@pytest.mark.parametrize(
    "error",
    [
        CheckpointSinkMismatchError("sink"),
        CDCInvalidCursorError("stale"),
    ],
)
def test_check_failures_block(
    monkeypatch: pytest.MonkeyPatch, error: Exception
) -> None:
    h = harness(monkeypatch)
    loads = iter([error])
    load = h.env.store.load

    def failing_load(*args: object) -> object:
        item = next(loads, None)
        if item is not None:
            raise item
        return load(*args)  # type: ignore[arg-type]

    monkeypatch.setattr(h.env.store, "load", failing_load)
    h.script.append(h.shutdown())

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)
    assert h.log.count("listener.start") == 1  # only after the recheck


def test_2000_still_ours_blocks_foreign_consumer(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    h = harness(monkeypatch)
    h.script.extend([CDCTerminalError("proxy held", code=2000), h.shutdown()])

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)
    assert any("reason=foreign_consumer" in e for e in h.events(caplog))


def test_2000_after_takeover_drops_fenced(monkeypatch: pytest.MonkeyPatch) -> None:
    h = harness(monkeypatch)

    def stolen() -> None:
        assert h.leases.release(h.tenure.lease)
        assert h.env.leases("pod-b").claim(NAME) is not None
        raise CDCTerminalError("proxy held", code=2000)

    h.script.append(stolen)

    assert h.bridge.run() == TenureOutcome("dropped", "fenced", failed=True)


def test_progress_deadline_releases_as_runtime_failure(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    h = harness(monkeypatch)
    h.script.extend([CDCRetryableError("overloaded", code=1211)] * 100)
    start = h.clock.monotonic()

    outcome = h.bridge.run()

    assert outcome == TenureOutcome("released", "progress_deadline", failed=True)
    elapsed = h.clock.monotonic() - start
    assert PROGRESS_DEADLINE_S <= elapsed < PROGRESS_DEADLINE_S + 0.5
    assert any(
        e.startswith("stream_released stream=s reason=progress_deadline")
        for e in h.events(caplog)
    )


def test_a_successful_step_resets_the_progress_window(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    retry = CDCRetryableError("overloaded", code=1211)
    # ~8 s of errors, a success, ~8 s more, then shutdown: never 10 s without progress.
    h.script.extend([retry] * 21 + [[]] + [retry] * 21 + [h.shutdown()])

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)


def test_idle_replies_never_trip_the_progress_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    h.guard = 1000
    start = h.clock.monotonic()

    def idle_until_a_minute() -> None:
        if h.clock.monotonic() - start >= 60:
            h.shutdown()()

    h.script.extend([idle_until_a_minute] * 999)

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)


def _size_error() -> KafkaException:
    return KafkaException(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE, "too large"))


def test_fatal_kafka_error_releases_as_runtime_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    h.script.append([record()])
    h.producers[0].fail["produce"].append(
        KafkaException(KafkaError(KafkaError._FATAL, "fatal", fatal=True))
    )

    assert h.bridge.run() == TenureOutcome("released", "runtime_failure", failed=True)
    assert "ack" not in h.log and "save" not in h.log


@pytest.mark.parametrize(
    ("transactional", "at"), [(False, "produce"), (False, "flush"), (True, "produce")]
)
def test_message_too_large_blocks_without_ack(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    transactional: bool,
    at: str,
) -> None:
    h = harness(monkeypatch, transactional=transactional)
    h.script.extend([[record()], h.shutdown()])
    h.producers[0].fail[at].append(_size_error())

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)
    assert "save" not in h.log and "ack" not in h.log
    if transactional:
        assert "abort" in h.log
    assert any("reason=record_too_large" in e for e in h.events(caplog))
    assert peek_cursor(h.env.store, NAME) is None


def test_failed_abort_after_message_too_large_still_blocks(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    h = harness(monkeypatch, transactional=True)
    h.script.extend([[record()], h.shutdown()])
    h.producers[0].fail["produce"].append(_size_error())
    h.producers[0].fail["abort"].append(
        KafkaException(KafkaError(KafkaError._TIMED_OUT, "abort timed out"))
    )

    assert h.bridge.run().reason == "shutdown"
    assert any("reason=record_too_large" in e for e in h.events(caplog))


def test_ack_retries_exhausted_releases_after_the_save(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    h.script.append([record()])
    h.ack_errors.extend([CDCRetryableError("overloaded", code=1211)] * 3)

    assert h.bridge.run() == TenureOutcome("released", "runtime_failure", failed=True)
    assert h.log.count("ack") == 3
    assert peek_cursor(h.env.store, NAME) == CheckpointCursor(1, 11)


def test_retryable_poll_error_retries_in_place(monkeypatch: pytest.MonkeyPatch) -> None:
    h = harness(monkeypatch)
    h.script.extend(
        [CDCRetryableError("overloaded", code=1211), [record(3)], h.shutdown()]
    )

    assert h.bridge.run().reason == "shutdown"
    assert len(h.listeners) == 1 and len(h.producers) == 1
    assert h.bridge.metrics.errors_retried == 1
    assert h.bridge.mutations_published == 3


def test_closed_producer_rebuilds_from_the_checkpoint_without_claiming(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    epoch = h.tenure.lease.epoch
    h.script.extend([[record()], [record()], h.shutdown()])
    h.producers[0].fail["flush"].append(TimeoutError("flush timed out"))

    assert h.bridge.run().reason == "shutdown"
    assert len(h.producers) == 2 and len(h.listeners) == 2
    assert h.listener_kwargs[1]["cursor"] is None  # nothing was saved yet
    assert h.bridge.batches_acked == 1
    assert decode_owner(owner(h)).epoch == epoch  # type: ignore[union-attr]


def test_one_flush_timeout_does_not_trip_the_progress_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    timeout = h.config.pipeline.flush_timeout_seconds
    h.script.extend([[record()], [record()], h.shutdown()])
    producer = h.producers[0]
    close = producer.close

    def timed_out() -> None:
        h.clock.advance(timeout)
        raise TimeoutError("flush timed out")

    def blocking_close(timeout: float = 10.0) -> None:
        # message.timeout.ms=0: an unreachable broker holds close's flush the full
        # timeout.
        if not producer.closed:
            h.clock.advance(timeout)
        close(timeout)

    producer.fail["flush"].append(timed_out)
    monkeypatch.setattr(producer, "close", blocking_close)

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)
    assert h.bridge.batches_acked == 1


def _held(h: Harness, seconds: float, reply: list[Any]) -> Callable[[], list[Any]]:
    """A consume the proxy holds ``seconds`` before replying."""

    def hold() -> list[Any]:
        h.clock.advance(seconds)
        return reply

    return hold


def _flush_timeout(h: Harness) -> Callable[[], None]:
    def timed_out() -> None:
        h.clock.advance(h.config.pipeline.flush_timeout_seconds)
        raise TimeoutError("flush timed out")

    return timed_out


def test_late_reply_then_one_flush_timeout_does_not_trip_the_progress_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    h.script.extend([_held(h, 5.0, [record()]), [record()], h.shutdown()])
    h.producers[0].fail["flush"].append(_flush_timeout(h))

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)
    assert h.bridge.batches_acked == 1


def test_idle_backoff_and_held_consume_do_not_count_toward_the_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(
        monkeypatch, pipeline={"backoff_base_seconds": 1.0, "backoff_max_seconds": 1.0}
    )
    h.script.extend(
        [_held(h, 4.0, []), _held(h, 4.0, [record()]), [record()], h.shutdown()]
    )
    h.producers[0].fail["flush"].append(_flush_timeout(h))

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)
    assert h.bridge.batches_acked == 1


def test_repeated_flush_timeouts_still_release_at_the_progress_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    h.script.extend([[record()]] * 50)
    timeout = h.config.pipeline.flush_timeout_seconds

    def new_failing_producer() -> FakeProducer:
        producer = h.new_producer()
        producer.fail["flush"].extend([_flush_timeout(h)] * 5)
        return producer

    monkeypatch.setattr(h.bridge, "_producer_factory", new_failing_producer)
    h.producers[0].fail["flush"].append(_flush_timeout(h))
    start = h.clock.monotonic()

    outcome = h.bridge.run()

    assert outcome == TenureOutcome("released", "progress_deadline", failed=True)
    elapsed = h.clock.monotonic() - start
    assert PROGRESS_DEADLINE_S <= elapsed < PROGRESS_DEADLINE_S + timeout
    assert h.bridge.batches_acked == 0


def test_serialization_failure_rebuilds_from_the_saved_cursor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    h.script.extend([[record()], SerializationError("bad"), [record()], h.shutdown()])

    assert h.bridge.run().reason == "shutdown"
    assert h.listener_kwargs[1]["cursor"] == CheckpointCursor(1, 11)
    assert h.log.count("restore_ack") == 1
    assert peek_cursor(h.env.store, NAME) == CheckpointCursor(1, 12)


def test_failed_rebuild_backs_off_and_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    h = harness(monkeypatch)
    h.script.extend([SerializationError("bad"), [record()], h.shutdown()])
    h.start_errors.extend([None, RuntimeError("fdb down")])  # type: ignore[list-item]
    h.start_errors[0] = lambda: None

    assert h.bridge.run().reason == "shutdown"
    assert h.log.count("listener.start") == 3
    assert h.bridge.batches_acked == 1


def test_resume_restores_the_ack_through_the_fence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    h.env.store.save(NAME, CheckpointCursor(1, 40), h.tenure.lease)
    h.log.clear()
    h.script.append(h.shutdown())

    assert h.bridge.run().reason == "shutdown"
    assert h.listener_kwargs[0]["cursor"] == CheckpointCursor(1, 40)
    assert h.log[:2] == ["listener.start", "restore_ack"]


def test_shutdown_during_resumed_start_never_consumes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    h.env.store.save(NAME, CheckpointCursor(1, 40), h.tenure.lease)
    h.start_errors.append(h.shutdown())

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)
    assert "poll" not in h.log and "ack" not in h.log
    assert h.listener.closed and h.producers[0].closed


def test_release_requested_before_run_builds_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    h.shutdown()()

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)
    assert h.log == ["producer.close"]


def test_transactional_take_inits_the_spare_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch, transactional=True)
    h.script.extend([[record()], h.shutdown()])

    assert h.bridge.run().reason == "shutdown"
    assert h.log[:8] == [
        "init_transactions",
        "listener.start",
        "poll",
        "begin",
        "produce",
        "commit",
        "save",
        "ack",
    ]
    assert len(h.producers) == 1


def test_shutdown_before_the_listener_exists_never_consumes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch, transactional=True)
    h.producers[0].fail["init_transactions"].append(h.shutdown())

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)
    assert "poll" not in h.log


def test_init_transactions_failure_releases(monkeypatch: pytest.MonkeyPatch) -> None:
    h = harness(monkeypatch, transactional=True)
    h.producers[0].fail["init_transactions"].append(
        KafkaException(KafkaError(KafkaError._TIMED_OUT, "init"))
    )

    assert h.bridge.run() == TenureOutcome("released", "runtime_failure", failed=True)
    assert "listener.start" not in h.log


def _retriable_commit() -> KafkaException:
    return KafkaException(KafkaError(KafkaError._TIMED_OUT, "commit", retriable=True))


def test_rebuild_waits_for_an_outstanding_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch, transactional=True)
    h.script.extend([[record()], h.shutdown()])
    h.producers[0].fail["commit"].extend([_retriable_commit()] * 3)

    assert h.bridge.run().reason == "shutdown"
    assert len(h.producers) == 1  # no rebuild while the commit was outstanding
    assert h.log.count("commit") == 4
    assert peek_cursor(h.env.store, NAME) == CheckpointCursor(1, 11)


def test_commit_retries_stop_before_the_progress_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch, transactional=True)
    h.script.append([record()])
    timeout = h.config.pipeline.flush_timeout_seconds
    start = h.clock.monotonic()
    attempts: list[float] = []
    released_at: list[float] = []

    def commit() -> None:
        if h.listener.stopping:  # the release path; let it finish
            released_at.append(h.clock.monotonic() - start)
            return
        attempts.append(h.clock.monotonic() - start)
        h.clock.advance(timeout)
        raise _retriable_commit()

    h.producers[0].fail["commit"].extend([commit] * 20)

    outcome = h.bridge.run()

    assert outcome == TenureOutcome("released", "progress_deadline", failed=True)
    assert max(attempts) < PROGRESS_DEADLINE_S
    assert released_at[0] <= PROGRESS_DEADLINE_S + timeout
    assert peek_cursor(h.env.store, NAME) == CheckpointCursor(1, 11)


def test_shutdown_finishes_an_outstanding_commit_before_closing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch, transactional=True)
    h.script.append([record()])

    def shutdown_then_fail() -> None:
        h.shutdown()()
        raise _retriable_commit()

    h.producers[0].fail["commit"].extend(
        [_retriable_commit(), _retriable_commit(), shutdown_then_fail]
    )

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)
    tail = h.log[len(h.log) - 1 - h.log[::-1].index("cancel_pending") :]
    assert tail == [
        "cancel_pending",
        "commit",
        "save",
        "ack",
        "producer.close",
        "listener.close",
    ]
    assert peek_cursor(h.env.store, NAME) == CheckpointCursor(1, 11)


def test_idle_backoff_runs_on_the_injected_clock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(
        monkeypatch, pipeline={"backoff_base_seconds": 2.0, "backoff_max_seconds": 60.0}
    )
    h.script.extend([[], CDCRetryableError("overloaded", code=1211), h.shutdown()])
    start = h.clock.monotonic()

    assert h.bridge.run().reason == "shutdown"
    assert h.clock.monotonic() - start == 2.0 + 3.0


def test_lease_for_another_stream_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    h = harness(monkeypatch)
    with pytest.raises(ValueError, match="another stream"):
        Bridge(
            h.tenure,
            StreamSpec(b"other", "t", None),
            h.config,
            client=h.client,
            store=h.env.store,
            leases=h.leases,
            producer=None,
            producer_factory=h.new_producer,
            clock=h.clock,
        )


def test_an_unexpected_error_outside_the_step_releases(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    h = harness(monkeypatch)
    h.script.append([object()])  # produced and acked, but cannot be tallied

    assert h.bridge.run() == TenureOutcome("released", "runtime_failure", failed=True)
    assert any(
        e.startswith("stream_released stream=s reason=runtime_failure")
        and "error=" in e
        for e in h.events(caplog)
    )


def test_signal_lost_from_another_thread_mid_step_does_not_wait_for_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)
    h.script.append([record()])
    returned: list[bool] = []

    def from_renew_thread() -> None:
        thread = threading.Thread(target=h.bridge.signal_lost, args=("lease_lost",))
        thread.start()
        thread.join(5)
        returned.append(not thread.is_alive())

    h.producers[0].fail["flush"].append(from_renew_thread)
    tripped_at = h.clock.monotonic()

    assert h.bridge.run() == TenureOutcome("dropped", "lease_lost", failed=True)
    assert returned == [True]
    assert "save" not in h.log
    assert h.clock.monotonic() - tripped_at <= STOP_BUDGET_S


def test_close_errors_do_not_stop_the_release(monkeypatch: pytest.MonkeyPatch) -> None:
    h = harness(monkeypatch)
    h.script.append(h.shutdown())

    def broken_close(timeout: float = 10.0) -> None:
        raise RuntimeError("close failed")

    monkeypatch.setattr(h.producers[0], "close", broken_close)

    assert h.bridge.run() == TenureOutcome("released", "shutdown", failed=False)
    assert h.listener.closed


def test_transaction_abort_rebuilds_and_replays(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch, transactional=True)
    h.script.extend([[record()], [record()], h.shutdown()])
    h.producers[0].fail["commit"].append(
        KafkaException(KafkaError(KafkaError._FENCED, "abort", txn_requires_abort=True))
    )

    assert h.bridge.run().reason == "shutdown"
    assert "abort" in h.log
    assert len(h.producers) == 2 and len(h.listeners) == 2
    assert h.bridge.batches_acked == 1


def test_unexpectedly_closed_listener_rebuilds(monkeypatch: pytest.MonkeyPatch) -> None:
    h = harness(monkeypatch)
    h.script.extend(
        [CDCConsumerClosedError("closed underneath"), [record()], h.shutdown()]
    )

    assert h.bridge.run().reason == "shutdown"
    assert len(h.listeners) == 2
    assert h.bridge.batches_acked == 1


def test_2000_with_an_unreadable_owner_ends_blocked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch)

    def corrupt() -> None:
        h.env.put(h.env.store.subspace.pack((NAME, "owner")), b"bad")
        raise CDCTerminalError("proxy held", code=2000)

    h.script.append(corrupt)

    assert h.bridge.run() == TenureOutcome("blocked", "unreadable_owner", failed=False)


def test_2000_whose_owner_check_fails_retries(monkeypatch: pytest.MonkeyPatch) -> None:
    h = harness(monkeypatch)
    h.script.extend([CDCTerminalError("proxy held", code=2000), [], h.shutdown()])
    verify = h.env.store.verify_owner
    failures = iter([CheckpointWriteError("timeout")])

    def flaky_verify(*args: object) -> None:
        error = next(failures, None)
        if error is not None:
            raise error
        verify(*args)  # type: ignore[arg-type]

    monkeypatch.setattr(h.env.store, "verify_owner", flaky_verify)

    assert h.bridge.run().reason == "shutdown"
    assert h.bridge.blocked_reason is None


def test_blocked_recheck_rides_out_transient_errors(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    h = harness(monkeypatch, streams=[])
    outcomes = iter([[], CheckpointWriteError("timeout"), [STREAM]])

    def listing() -> list[object]:
        item = next(outcomes, [STREAM])
        if isinstance(item, Exception):
            raise item
        return item

    h.streams = listing
    h.script.append(h.shutdown())

    assert h.bridge.run().reason == "shutdown"
    assert len([e for e in h.events(caplog) if e.startswith("stream_blocked")]) == 1


def test_blocked_recheck_that_cannot_init_transactions_releases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    h = harness(monkeypatch, transactional=True, streams=[])
    lists = iter([[]])
    h.streams = lambda: next(lists, [STREAM])
    new_producer = h.new_producer

    def failing_producer() -> FakeProducer:
        producer = new_producer()
        producer.fail["init_transactions"].append(
            KafkaException(KafkaError(KafkaError._TIMED_OUT, "init"))
        )
        return producer

    monkeypatch.setattr(h.bridge, "_producer_factory", failing_producer)

    assert h.bridge.run() == TenureOutcome("released", "runtime_failure", failed=True)


def test_drop_during_a_runtime_failure_release(monkeypatch: pytest.MonkeyPatch) -> None:
    h = harness(monkeypatch)
    h.script.append([object()])  # fails outside the step
    h.producers[0].fail["flush"].append(lambda: None)
    monkeypatch.setattr(
        h.leases, "release", lambda lease: pytest.fail("released after drop")
    )

    def lose_on_close(timeout: float = 10.0) -> None:
        h.bridge.signal_lost("lease_lost")

    monkeypatch.setattr(h.producers[0], "close", lose_on_close)

    assert h.bridge.run() == TenureOutcome("dropped", "lease_lost", failed=True)
