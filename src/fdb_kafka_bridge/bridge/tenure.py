"""Per-tenure state shared with the pod, tenure outcomes and the error mapping.

A tenure is one leader's hold on one stream, from a committed claim to its release
or drop. ``classify`` is the FAILOVER-SPEC §Error mapping table as a pure function;
``release_or_classify`` is the only caller of ``Leases.release``.
"""

import logging
import threading
from dataclasses import dataclass
from typing import Literal

from confluent_kafka import KafkaException

from fdb_kafka_bridge.bridge.events import log_event
from fdb_kafka_bridge.bridge.startup import StartupError
from fdb_kafka_bridge.cdc.checkpoint import (
    CheckpointFencedError,
    CheckpointFormatError,
    CheckpointOverlapError,
    CheckpointRegressionError,
    CheckpointSinkMismatchError,
    CheckpointStreamMismatchError,
)
from fdb_kafka_bridge.cdc.errors import (
    CDCInvalidCursorError,
    CDCRetryableError,
    CDCTerminalError,
)
from fdb_kafka_bridge.cdc.lease import Lease, Leases
from fdb_kafka_bridge.kafka import is_fatal_kafka_error, is_message_too_large_error
from fdb_kafka_bridge.serialization.errors import (
    RecordTooLargeError,
    SerializationError,
)

FDB_TRANSACTION_TOO_OLD = 1007
FDB_CLIENT_INVALID_OPERATION = 2000


@dataclass(eq=False)
class Tenure:
    """One claimed tenure, shared between its tenure thread and the renew thread.

    Attributes:
        lease: The claimed lease.
        lost: Set once the tenure must stop; never cleared.
        last_ok_start: Start of the latest committed renew (initially the claim's
            ``Claimed.started``). Written only by the renew thread; the self-drop
            deadline is ``last_ok_start + SELF_DROP_S``.
    """

    lease: Lease
    lost: threading.Event
    last_ok_start: float


@dataclass(frozen=True)
class TenureOutcome:
    """How a tenure ended.

    Attributes:
        kind: ``released`` (lease released), ``dropped`` (stopped without
            releasing; the lease goes stale) or ``blocked`` (owner record
            unreadable, so the lease can be neither renewed nor released).
        reason: Event reason, e.g. ``shutdown``, ``runtime_failure``, ``fenced``.
        failed: Whether it counts toward the re-claim cooldown and
            ``stream_failing``.
    """

    kind: Literal["released", "dropped", "blocked"]
    reason: str
    failed: bool


@dataclass(frozen=True)
class Action:
    """What the tenure does about an error.

    Attributes:
        kind: ``retry`` in place, ``block`` the stream, ``drop`` the tenure,
            ``release`` it as a runtime failure, or ``check_owner`` (re-read the
            owner record: another tenure means drop, still ours means block).
        reason: Block, drop or release reason; empty for ``retry`` and
            ``check_owner``.
    """

    kind: Literal["retry", "block", "drop", "release", "check_owner"]
    reason: str = ""


class TenureLostError(BaseException):
    """The tenure lost its lease or passed its self-drop deadline.

    A ``BaseException`` so no ``except Exception`` between a gate and the run loop
    can retry past it.
    """


class AckRetriesExhaustedError(CDCRetryableError):
    """Every acknowledgement attempt for a checkpointed reply failed transiently."""


class InitTransactionsError(Exception):
    """``init_transactions()`` failed on a tenure's producer."""


_BLOCKING: tuple[tuple[type[Exception], str], ...] = (
    (CheckpointSinkMismatchError, "sink_mismatch"),
    (CheckpointStreamMismatchError, "stream_mismatch"),
    (CheckpointFormatError, "checkpoint_format"),
    (CheckpointRegressionError, "regression"),
    (CheckpointOverlapError, "checkpoint_overlap"),
    (CDCInvalidCursorError, "invalid_cursor"),
    (RecordTooLargeError, "record_too_large"),
)


def classify(exc: Exception) -> Action:
    """Map an error raised inside a tenure to the tenure's response.

    Precondition: the caller has already handled a lost or self-dropped tenure
    and a requested release, whose purge and cancel produce follow-on errors.

    Args:
        exc: The error.

    Returns:
        The action to take.
    """
    if isinstance(exc, StartupError):
        return Action("block", exc.reason)
    if isinstance(exc, CheckpointFencedError):
        return Action("drop", "fenced")
    for kind, reason in _BLOCKING:
        if isinstance(exc, kind):
            return Action("block", reason)
    if is_message_too_large_error(exc):
        return Action("block", "record_too_large")
    if isinstance(exc, CDCTerminalError):
        if exc.code == FDB_TRANSACTION_TOO_OLD:
            return Action("block", "invalid_cursor")
        if exc.code == FDB_CLIENT_INVALID_OPERATION:
            return Action("check_owner")
        return Action("release", "runtime_failure")
    if isinstance(exc, (InitTransactionsError, AckRetriesExhaustedError)):
        return Action("release", "runtime_failure")
    if isinstance(exc, KafkaException) and is_fatal_kafka_error(exc):
        return Action("release", "runtime_failure")
    # Deterministic: the same value fails the same way on every resume.
    if isinstance(exc, ValueError) and not isinstance(exc, SerializationError):
        return Action("block", "invalid_config")
    return Action("retry")


def release_or_classify(
    leases: Leases,
    lease: Lease,
    reason: str,
    *,
    failed: bool,
    tenure_ms: int,
    error: BaseException | None = None,
) -> TenureOutcome:
    """Release ``lease`` and log the outcome.

    The only path to ``Leases.release``. An unreadable owner record cannot be
    released or renewed, so the tenure ends blocked and every pod's watcher keeps
    the stream unclaimed.

    Args:
        leases: The pod's lease transactions.
        lease: Tenure to release.
        reason: Release reason (``shutdown``, ``runtime_failure``, ...).
        failed: Whether a successful release still counts as a failure.
        tenure_ms: Tenure length so far, for the event.
        error: The failure that caused a runtime-failure release, if any.

    Returns:
        ``released``; ``dropped release_failed`` if the record no longer shows
        this tenure or the release transaction failed; or ``blocked
        unreadable_owner``.
    """
    stream, epoch = lease.stream_name, lease.epoch
    try:
        released = leases.release(lease)
    except CheckpointFormatError as exc:
        log_event(
            "stream_blocked",
            level=logging.ERROR,
            stream=stream,
            reason="unreadable_owner",
            epoch=epoch,
            error=exc,
        )
        return TenureOutcome("blocked", "unreadable_owner", failed=False)
    if not released:
        log_event(
            "stream_dropped",
            level=logging.WARNING,
            stream=stream,
            reason="release_failed",
            epoch=epoch,
        )
        return TenureOutcome("dropped", "release_failed", failed=True)
    fields: dict[str, object] = {
        "stream": stream,
        "reason": reason,
        "epoch": epoch,
        "tenure_ms": tenure_ms,
    }
    if error is not None:
        fields["error"] = error
    log_event(
        "stream_released",
        level=logging.WARNING if failed else logging.INFO,
        **fields,
    )
    return TenureOutcome("released", reason, failed=failed)
