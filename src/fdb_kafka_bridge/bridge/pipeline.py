"""Core bridge pipeline: CDC poll → Kafka produce → checkpoint → acknowledge.

Each :meth:`BridgePipeline.step` processes exactly one CDC reply. When the
producer is transactional the step wraps the batch in a Kafka transaction so
``read_committed`` consumers observe it atomically. When non-transactional,
records are flushed before the CDC cursor is checkpointed and acknowledged.

Neither mode is cross-system exactly-once. A crash after Kafka delivery but
before the checkpoint is durable makes FDB replay the batch. A crash after
the checkpoint and before ``acknowledge()`` is closed on resume, because the
listener re-acknowledges a restored cursor. Both modes are at-least-once.

Kafka failures do not acknowledge FDB. A failed idempotent step closes the
producer, which flushes and then purges queued messages. Because some messages
may have reached the broker, downstream consumers may see duplicate records
upon replay, but at-least-once is preserved because FDB is not acknowledged.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, NoReturn

from confluent_kafka import KafkaException

from fdb_kafka_bridge.bridge.config import BridgeConfig
from fdb_kafka_bridge.bridge.events import log_event
from fdb_kafka_bridge.bridge.startup import StreamSpec, check_stream
from fdb_kafka_bridge.bridge.tenure import (
    AckRetriesExhaustedError,
    Action,
    InitTransactionsError,
    Tenure,
    TenureLostError,
    TenureOutcome,
    classify,
    release_or_classify,
)
from fdb_kafka_bridge.cdc.checkpoint import (
    CheckpointFencedError,
    CheckpointFormatError,
    CheckpointStore,
)
from fdb_kafka_bridge.cdc.client import FDBClient
from fdb_kafka_bridge.cdc.errors import CDCConsumerClosedError, CDCRetryableError
from fdb_kafka_bridge.cdc.lease import (
    BLOCKED_RECHECK_S,
    PROGRESS_DEADLINE_S,
    SELF_DROP_S,
    Clock,
    Leases,
    SystemClock,
)
from fdb_kafka_bridge.cdc.listener import FDBMutationListener
from fdb_kafka_bridge.kafka import MutationProducer, is_fatal_kafka_error
from fdbkafka.cdc.v1 import mutations_pb2

logger = logging.getLogger(__name__)

DEFAULT_ACK_RETRIES: int = 3
DEFAULT_ACK_RETRY_DELAY_SECONDS: float = 0.2
DEFAULT_COMMIT_RETRIES: int = 3
DEFAULT_COMMIT_RETRY_DELAY_SECONDS: float = 0.2
DEFAULT_FLUSH_TIMEOUT_SECONDS: float = 5.0

Checkpoint = Callable[[Any], None]

_KAFKA_ERROR_FLAGS: tuple[str, ...] = ("fatal", "retriable", "txn_requires_abort")


def _kafka_error(exc: KafkaException) -> Any | None:
    """Return the librdkafka error carried by ``exc``, if it has one."""
    if not exc.args:
        return None
    error = exc.args[0]
    if any(callable(getattr(error, name, None)) for name in _KAFKA_ERROR_FLAGS):
        return error
    return None


def _flag(error: Any, name: str) -> bool:
    """Return whether ``error.name()`` is true."""
    method = getattr(error, name, None)
    return callable(method) and method() is True


def _require_retries(name: str, value: int) -> None:
    """Reject a retry budget that would skip the operation."""
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} must be an integer >= 1")


def _require_delay(name: str, value: float) -> None:
    """Reject a negative or non-numeric backoff."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be a non-negative number")
    if value < 0:
        raise ValueError(f"{name} must be a non-negative number")


class BridgePipeline:
    """Poll one CDC reply, publish it, checkpoint the cursor, then acknowledge.

    The pipeline does not own the listener or producer lifecycle. The caller
    creates, starts, and closes them. ``checkpoint`` runs only after Kafka
    delivery has succeeded. If it raises, FDB is not acknowledged, and the
    next :meth:`step` retries the checkpoint without polling or producing.

    A retriable ``commit_transaction()`` failure is retried. The transaction
    is aborted only when the error is fatal-free and either not retriable or
    ``txn_requires_abort()`` is true. If the retriable budget runs out, the
    transaction stays open and the next :meth:`step` retries the commit.
    Closing the producer in that state aborts a commit that may still be
    finishing on the broker.
    """

    def __init__(
        self,
        listener: FDBMutationListener,
        producer: MutationProducer,
        topic: str,
        checkpoint: Checkpoint,
        *,
        partition_key: bytes | None = None,
        ack_retries: int = DEFAULT_ACK_RETRIES,
        ack_retry_delay_seconds: float = DEFAULT_ACK_RETRY_DELAY_SECONDS,
        commit_retries: int = DEFAULT_COMMIT_RETRIES,
        commit_retry_delay_seconds: float = DEFAULT_COMMIT_RETRY_DELAY_SECONDS,
        flush_timeout_seconds: float = DEFAULT_FLUSH_TIMEOUT_SECONDS,
        before_ack: Callable[[], None] | None = None,
        clock: Clock | None = None,
        gate: Callable[[], None] | None = None,
        deadline: Callable[[], float] | None = None,
    ) -> None:
        """Bind a listener and producer to one topic.

        Args:
            listener: A started CDC mutation listener.
            producer: A Kafka mutation producer. Call ``init_transactions``
                before the first step when using a transactional producer.
            topic: Destination Kafka topic.
            checkpoint: Persists the cursor from ``get_position()`` after
                Kafka delivery and before acknowledgement.
            partition_key: Kafka record key for every record in a step. When
                omitted, the listener's ``raw_stream_name`` or ``stream_name``
                is used. Null keys are rejected because librdkafka's default
                partitioner spreads them across partitions.
            ack_retries: Attempts for a transient FDB acknowledgement failure.
            ack_retry_delay_seconds: Pause between acknowledgement attempts.
            commit_retries: Attempts for a retriable transactional commit.
            commit_retry_delay_seconds: Pause between commit attempts.
            flush_timeout_seconds: Maximum wait for message delivery during a
                flush or one transactional commit attempt.
            before_ack: Optional ownership check before every ack attempt.
            clock: Time source for retry backoff. Defaults to ``SystemClock``.
            gate: Called before every consume, produce, flush, commit, save and
                ack attempt, and before closing the producer after a failed flush;
                raises to stop the step before that call.
            deadline: Returns the ``clock.monotonic()`` time a step must end by.
                A commit retry that could not finish by then is not started;
                the step raises the last commit error instead. The first
                attempt of a step is always made.

        Raises:
            ValueError: If the partition key is empty, or a retry count is
                less than 1, or a delay/timeout is negative or zero.
            TypeError: If a delay or timeout is not a number, or partition_key
                is not bytes or None.
        """
        _require_retries("ack_retries", ack_retries)
        _require_retries("commit_retries", commit_retries)
        _require_delay("ack_retry_delay_seconds", ack_retry_delay_seconds)
        _require_delay("commit_retry_delay_seconds", commit_retry_delay_seconds)
        _require_delay("flush_timeout_seconds", flush_timeout_seconds)
        if flush_timeout_seconds <= 0:
            raise ValueError("flush_timeout_seconds must be positive")

        self._listener = listener
        self._producer = producer
        self._topic = topic
        self._checkpoint = checkpoint
        self._before_ack = before_ack
        self._gate: Callable[[], None] = gate or _open_gate
        self._deadline = deadline
        self._clock: Clock = clock or SystemClock()
        self._partition_key = _resolve_partition_key(listener, partition_key)
        self._ack_retries = ack_retries
        self._ack_retry_delay_seconds = float(ack_retry_delay_seconds)
        self._commit_retries = commit_retries
        self._commit_retry_delay_seconds = float(commit_retry_delay_seconds)
        self._flush_timeout_seconds = float(flush_timeout_seconds)
        self._pending_count = 0
        # Kafka has the batch. The cursor is not yet acknowledged.
        self._delivered_unacked = False
        # Whether the checkpoint callback has run successfully for the current batch.
        self._checkpointed = False
        # commit_transaction() was retriable. Do not abort; retry the commit.
        self._commit_outstanding = False

    @property
    def commit_outstanding(self) -> bool:
        """Whether a Kafka transaction commit is in progress / needs retry."""
        return self._commit_outstanding

    @property
    def delivered_unacked(self) -> bool:
        """Whether Kafka has the current reply and FDB has not acknowledged it."""
        return self._delivered_unacked

    @property
    def checkpointed(self) -> bool:
        """Whether the current reply's cursor is saved and only its ack remains."""
        return self._checkpointed

    def step(self) -> int:
        """Process one CDC reply, or finish a delivery already in progress.

        Returns:
            The number of records published. Zero when the reply was empty.

        Raises:
            KafkaException: Delivery or transaction failure. FDB was not
                acknowledged. A fatal error means the producer must be
                replaced and the listener closed. A non-fatal transactional
                abort aborts the transaction; close the listener and resume
                from the last checkpoint (the transactional producer is
                reusable). A retriable commit whose budget is exhausted leaves
                the transaction open; call ``step`` again and do not close
                the producer.
            BufferError: The local produce queue was full. The idempotent
                producer has been closed. A transactional batch was aborted
                (close the listener and resume from the last checkpoint).
            TimeoutError: Idempotent flush timed out. The producer has been
                closed. FDB was not acknowledged.
            RuntimeError: The producer is closed or in a fatal error state.
                The producer must be replaced and the listener closed.
            AckRetriesExhaustedError: Every acknowledgement attempt failed
                transiently after Kafka delivery and checkpoint (call ``step``
                again to retry the ack).
            CDCRetryableError: Transient FDB error during ``poll_records()``;
                nothing was delivered.
            CDCTerminalError: Non-recoverable CDC error (e.g. stream removed).
            CDCConsumerClosedError: The listener was closed.
            CDCError: Underlying FDB CDC error.
            SerializationError: Mutation could not be serialized into a valid
                Protobuf record.
            Exception: ``checkpoint`` failed. FDB was not acknowledged. Call
                ``step`` again to retry the checkpoint without republishing.
            BaseException: Whatever ``gate`` raised.
        """
        if self._commit_outstanding or self._delivered_unacked:
            return self._finish_delivery()

        self._gate()
        records = self._listener.poll_records()
        if not records:
            return 0

        if self._producer.transactional:
            self._begin_and_produce(records)
        else:
            self._produce_and_flush(records)
        self._pending_count = len(records)
        return self._finish_delivery()

    def _produce_all(self, records: list[mutations_pb2.FDBMutationRecord]) -> None:
        """Enqueue every record under the same partition key."""
        for record in records:
            # Per record, so a large reply cannot refill a just-purged queue.
            self._gate()
            self._producer.produce(self._topic, record, key=self._partition_key)

    def _produce_and_flush(
        self, records: list[mutations_pb2.FDBMutationRecord]
    ) -> None:
        """Publish a non-transactional batch, or close the producer and raise."""
        try:
            self._produce_all(records)
            self._gate()
            self._producer.flush_or_raise(self._flush_timeout_seconds)
        except (KafkaException, BufferError, TimeoutError, RuntimeError):
            # A purge fails the flush; a dropped tenure must not then close at
            # all. Close without waiting: message.timeout.ms=0 would hold any
            # flush timeout in full on a dead broker, eating the progress
            # window, and the batch replays from the checkpoint regardless.
            self._gate()
            self._producer.close(timeout=0)
            raise
        self._delivered_unacked = True

    def _begin_and_produce(
        self, records: list[mutations_pb2.FDBMutationRecord]
    ) -> None:
        """Open a transaction and enqueue the batch. Commit happens later."""
        self._producer.begin_transaction()
        try:
            self._produce_all(records)
        except (KafkaException, BufferError) as exc:
            self._abort_and_raise(exc)
        self._commit_outstanding = True

    def _finish_delivery(self) -> int:
        """Commit if needed, then checkpoint and acknowledge."""
        if self._commit_outstanding:
            self._commit_with_retry()
            self._commit_outstanding = False
            self._delivered_unacked = True
        self._checkpoint_and_acknowledge()
        self._delivered_unacked = False
        return self._pending_count

    def _commit_with_retry(self) -> None:
        """Retry a retriable commit. Abort only when the transaction is dead."""
        last_exc: KafkaException | None = None
        for attempt in range(1, self._commit_retries + 1):
            self._gate()
            try:
                self._producer.commit_transaction(self._flush_timeout_seconds)
                return
            except RuntimeError:
                self._commit_outstanding = False
                raise
            except KafkaException as exc:
                if is_fatal_kafka_error(exc):
                    self._commit_outstanding = False
                    self._producer.mark_fatal()
                    raise
                error = _kafka_error(exc)
                if (
                    error is None
                    or _flag(error, "txn_requires_abort")
                    or not _flag(error, "retriable")
                ):
                    self._commit_outstanding = False
                    self._abort_and_raise(exc)
                last_exc = exc
                logger.warning(
                    "Retriable Kafka commit failure (attempt %d/%d): %s",
                    attempt,
                    self._commit_retries,
                    exc,
                )
                if attempt == self._commit_retries or self._past_deadline(
                    self._commit_retry_delay_seconds + self._flush_timeout_seconds
                ):
                    break
                if self._commit_retry_delay_seconds > 0:
                    self._clock.sleep(self._commit_retry_delay_seconds)
        assert last_exc is not None
        raise last_exc

    def _past_deadline(self, needed: float) -> bool:
        """Whether ``needed`` more seconds would run past the step deadline."""
        return (
            self._deadline is not None
            and self._clock.monotonic() + needed > self._deadline()
        )

    def _abort_and_raise(self, exc: KafkaException | BufferError) -> NoReturn:
        """Abort the open transaction and raise ``exc``.

        A fatal Kafka error is re-raised without an abort. An abort failure
        is chained to ``exc``; the producer marks itself fatal.
        """
        if is_fatal_kafka_error(exc):
            self._producer.mark_fatal()
            raise exc
        try:
            self._producer.abort_transaction()
        except KafkaException as abort_exc:
            raise abort_exc from exc
        raise exc

    def _checkpoint_and_acknowledge(self) -> None:
        """Persist ``get_position()``, then acknowledge.

        A checkpoint failure skips the acknowledgement.
        """
        if not self._checkpointed:
            cursor = self._listener.get_position()
            self._gate()
            self._checkpoint(cursor)
            self._checkpointed = True
        self._acknowledge_with_retry()
        self._checkpointed = False

    def _acknowledge_with_retry(self) -> None:
        """Acknowledge the delivered reply, backing off on ``CDCRetryableError``."""
        last_err: CDCRetryableError | None = None
        for attempt in range(1, self._ack_retries + 1):
            self._gate()
            try:
                if self._before_ack is not None:
                    self._before_ack()
                self._listener.acknowledge()
                return
            except CDCRetryableError as exc:
                last_err = exc
                logger.warning(
                    "Transient FDB ack failure (attempt %d/%d): %s",
                    attempt,
                    self._ack_retries,
                    exc,
                )
                if attempt < self._ack_retries and self._ack_retry_delay_seconds > 0:
                    self._clock.sleep(self._ack_retry_delay_seconds)
        assert last_err is not None
        raise AckRetriesExhaustedError(str(last_err), code=last_err.code) from last_err


def _open_gate() -> None:
    """Gate for a pipeline outside any tenure."""


def _resolve_partition_key(
    listener: FDBMutationListener, partition_key: bytes | None
) -> bytes:
    """Return a non-empty key, deriving it from the listener when omitted.

    Raises:
        TypeError: If partition_key is not bytes or None.
        ValueError: If the derived or passed partition key is empty.
    """
    if partition_key is not None:
        if not isinstance(partition_key, (bytes, bytearray)):
            raise TypeError("partition_key must be bytes or None")
        resolved = bytes(partition_key)
    else:
        raw = getattr(listener, "raw_stream_name", None)
        if isinstance(raw, (bytes, bytearray)) and raw:
            resolved = bytes(raw)
        else:
            name = getattr(listener, "stream_name", None)
            resolved = name.encode("utf-8") if isinstance(name, str) else b""
    if not resolved:
        raise ValueError(
            "partition_key must be non-empty bytes, or the listener must "
            "expose a non-empty raw_stream_name or stream_name"
        )
    return resolved


@dataclass
class BridgeMetrics:
    """Runtime metrics for the autonomous bridge loop.

    Attributes:
        mutations_published: Total count of individual mutations published to Kafka.
        records_published: Total count of Kafka records published.
        batches_acked: Total count of CDC batches acknowledged back to FDB.
        errors_retried: Total count of transient errors caught and retried in the loop.
    """

    mutations_published: int = 0
    records_published: int = 0
    batches_acked: int = 0
    errors_retried: int = 0


class _RecordCountingListener:
    """Wrapper around FDBMutationListener to capture published records and counts."""

    def __init__(
        self, listener: FDBMutationListener, on_poll: Callable[[], None]
    ) -> None:
        """Bind the underlying CDC listener.

        Args:
            listener: Underlying FDBMutationListener instance.
            on_poll: Called after every poll that returns, with data or idle.
        """
        self._listener = listener
        self._on_poll = on_poll
        self._last_records: list[mutations_pb2.FDBMutationRecord] = []

    def poll_records(
        self, bridge_timestamp_ns: int | None = None
    ) -> list[mutations_pb2.FDBMutationRecord]:
        """Poll the underlying listener and buffer records for metric tallying.

        Args:
            bridge_timestamp_ns: Optional timestamp for record headers.

        Returns:
            List of polled Protobuf mutation records.
        """
        records = self._listener.poll_records(bridge_timestamp_ns=bridge_timestamp_ns)
        self._last_records = records
        self._on_poll()
        return records

    def pop_last_records(self) -> list[mutations_pb2.FDBMutationRecord]:
        """Return and clear the buffered records from the latest poll.

        Returns:
            List of Protobuf mutation records from the last successful poll.
        """
        records = self._last_records
        self._last_records = []
        return records

    def __getattr__(self, name: str) -> Any:
        """Delegate attribute access to the underlying listener."""
        return getattr(self._listener, name)


class Bridge:
    """Run one tenure: take the stream, stream it, then release or drop it.

    Built on the tenure thread after the claim commits. ``run`` performs the take
    (``init_transactions``, stream checks, first consume), then the
    poll → produce → flush → save → ack loop, and returns how the tenure ended.
    Stream-level conditions never raise: they block the stream in place (the lease
    stays held and renewed), drop the tenure, or release it.

    Every consume, produce, flush, commit, save and ack attempt is gated: once
    ``tenure.lost`` is set or the self-drop deadline passes, the call is never
    made. The pod-owned ``client``, ``store`` and ``leases`` are never closed here;
    the producer passed in, and every producer built later, is.
    """

    def __init__(
        self,
        tenure: Tenure,
        stream: StreamSpec,
        config: BridgeConfig,
        *,
        client: FDBClient,
        store: CheckpointStore,
        leases: Leases,
        producer: MutationProducer | None,
        producer_factory: Callable[[], MutationProducer],
        clock: Clock,
    ) -> None:
        """Bind a claimed tenure to the pod's handles.

        Args:
            tenure: The claimed tenure; its lease must be for ``stream.name``.
            stream: The stream to run.
            config: CDC listener knobs and the pipeline section.
            client: The pod's open FDB client.
            store: The pod's open checkpoint store.
            leases: The pod's lease transactions; used only to release.
            producer: The first producer (the pod's spare), not yet initialised
                for transactions, or None to build one with ``producer_factory``.
            producer_factory: Builds a fresh producer for every rebuild or resume.
            clock: Time source for every wait and deadline.

        Raises:
            ValueError: If the lease is for another stream.
        """
        if tenure.lease.stream_name != stream.name:
            raise ValueError("Tenure lease belongs to another stream")
        self._tenure = tenure
        self._stream = stream
        self.config = config
        self._client = client
        self._store = store
        self._leases = leases
        self._producer: MutationProducer | None = producer
        self._producer_factory = producer_factory
        self._clock = clock
        self.metrics = BridgeMetrics()
        self._listener: FDBMutationListener | None = None
        self._pipeline: BridgePipeline | None = None
        self._counting_listener: _RecordCountingListener | None = None
        # Set by signal_lost and request_release; never cleared, since both end
        # the tenure.
        self._wake = threading.Event()
        self._lost_reason: str | None = None
        self._release_request: tuple[str, float] | None = None
        self._blocked_reason: str | None = None
        self._started = clock.monotonic()
        self._progress_at = self._started
        # A step failed since the last successful one; a consume that returns
        # mid-streak (e.g. replaying the failed reply) is not progress.
        self._failing = False
        self._resume_version: int | None = None
        self._checks_logged = False
        self._first_consume_logged = False

    @property
    def mutations_published(self) -> int:
        """Total count of individual mutations published to Kafka."""
        return self.metrics.mutations_published

    @property
    def batches_acked(self) -> int:
        """Total count of CDC batches acknowledged back to FoundationDB."""
        return self.metrics.batches_acked

    @property
    def blocked_reason(self) -> str | None:
        """The block reason while the stream is blocked, else None."""
        return self._blocked_reason

    def signal_lost(self, reason: str) -> None:
        """Stop the tenure now: no further consume, produce, save or ack.

        Safe from any thread, without waiting for the run loop: it cancels a
        parked consume and purges the producer queue directly. The first reason
        recorded wins.

        Args:
            reason: Drop reason: ``lease_lost``, ``self_drop``, ``unreadable``
                (owner record unreadable; the tenure ends blocked), ``fenced``,
                ``budget_overrun``, or ``runtime_failure`` (only to stop the
                handles after ``run()`` escaped).
        """
        if self._lost_reason is None:
            self._lost_reason = reason
        self._tenure.lost.set()
        self._wake.set()
        # A handle assigned after these reads is caught by the post-build gate.
        listener, producer = self._listener, self._producer
        if listener is not None:
            listener.cancel_pending()
        if producer is not None:
            producer.purge()

    def request_release(self, reason: str, deadline: float) -> None:
        """Ask the tenure to finish its in-flight reply and release the lease.

        Safe from any thread. Ignored once the tenure is lost or a release was
        already requested.

        Args:
            reason: Release reason, e.g. ``shutdown``.
            deadline: ``clock.monotonic()`` time by which the release must
                commit; past it the tenure drops instead.
        """
        if self._tenure.lost.is_set() or self._release_request is not None:
            return
        self._release_request = (reason, deadline)
        self._wake.set()
        listener = self._listener
        if listener is not None:
            listener.cancel_pending()

    def run(self) -> TenureOutcome:
        """Run the tenure to its end.

        Returns:
            How the tenure ended. An unexpected error is logged and released as
            ``runtime_failure``.
        """
        self._started = self._progress_at = self._clock.monotonic()
        try:
            return self._run()
        except TenureLostError:
            return self._drop()
        except Exception as exc:
            logger.exception("Tenure for %r failed", self._stream.name)
            try:
                return self._release("runtime_failure", failed=True, error=exc)
            except TenureLostError:
                return self._drop()

    def _run(self) -> TenureOutcome:
        base = self.config.pipeline.backoff_base_seconds
        backoff = base
        rebuild = True
        while True:
            if self._release_request is not None:
                return self._release(self._release_request[0], failed=False)
            try:
                if rebuild or self._pipeline is None:
                    self._rebuild()
                    rebuild = False
                    # A release requested before the listener existed cancelled
                    # nothing; don't park a fresh consume.
                    if self._release_request is not None:
                        continue
                assert self._pipeline is not None
                assert self._counting_listener is not None
                published = self._pipeline.step()
                records = self._counting_listener.pop_last_records()
            except Exception as exc:
                self._gate()
                if self._release_request is not None:
                    return self._release(self._release_request[0], failed=False)
                action = self._resolve(exc)
                if action.kind == "release":
                    return self._release(action.reason, failed=True, error=exc)
                if action.kind == "block":
                    outcome = self._block(action.reason, exc)
                    if outcome is not None:
                        return outcome
                    rebuild, backoff = False, base
                    continue
                self.metrics.errors_retried += 1
                logger.warning(
                    "Recoverable error in tenure loop: %s", exc, exc_info=True
                )
                rebuild = rebuild or self._needs_rebuild(exc)
                self._failing = True
                if self._clock.monotonic() - self._progress_at >= PROGRESS_DEADLINE_S:
                    return self._release("progress_deadline", failed=True, error=exc)
                self._clock.wait(self._wake, backoff)
                backoff = min(backoff * 1.5, self.config.pipeline.backoff_max_seconds)
                continue

            self._progress_at = self._clock.monotonic()
            self._failing = False
            if not self._first_consume_logged:
                self._first_consume_logged = True
                self._log_phase("first_consume")
            if published == 0:
                self._clock.wait(self._wake, backoff)
                backoff = min(backoff * 1.5, self.config.pipeline.backoff_max_seconds)
                continue
            backoff = base
            self._tally(published, records)

    def _consumed(self) -> None:
        """Mark progress: a returned consume proves the listener is live."""
        if not self._failing:
            self._progress_at = self._clock.monotonic()

    def _tally(
        self, published: int, records: list[mutations_pb2.FDBMutationRecord]
    ) -> None:
        mutations = 0
        for record in records:
            if record.HasField("batch"):
                mutations += len(record.batch.mutations)
            elif record.HasField("mutation"):
                mutations += 1
        self.metrics.mutations_published += mutations
        self.metrics.records_published += len(records) if records else published
        self.metrics.batches_acked += 1

    def _gate(self) -> None:
        """Raise ``TenureLostError`` once the tenure is lost or past self-drop."""
        if not self._tenure.lost.is_set():
            if self._clock.monotonic() - self._tenure.last_ok_start <= SELF_DROP_S:
                return
            self.signal_lost("self_drop")
        raise TenureLostError(self._lost_reason)

    def _resolve(self, exc: Exception) -> Action:
        """Classify ``exc``, settling a 2000 by re-reading the owner record.

        Raises:
            TenureLostError: If the action is a drop.
        """
        action = classify(exc)
        if action.kind == "check_owner":
            action = self._check_owner()
        if action.kind == "drop":
            self.signal_lost(action.reason)
            raise TenureLostError(action.reason)
        return action

    def _check_owner(self) -> Action:
        """Another tenure holds the record: drop; still ours: a foreign consumer."""
        try:
            self._store.verify_owner(self._stream.name, self._tenure.lease)
        except CheckpointFencedError:
            return Action("drop", "fenced")
        except CheckpointFormatError:
            return Action("drop", "unreadable")
        except Exception:
            logger.warning("Owner check after error 2000 failed", exc_info=True)
            return Action("retry")
        return Action("block", "foreign_consumer")

    def _before_ack(self) -> None:
        self._gate()
        self._store.verify_owner(self._stream.name, self._tenure.lease)

    def _save(self, position: Any) -> None:
        self._store.save(self._stream.name, position, self._tenure.lease)

    def _rebuild(self) -> None:
        """Build the pipeline, replacing any existing handles; never claims.

        A no-op while a transactional commit is outstanding: closing the
        producer would abort a commit that may still complete, so the next
        ``step()`` retries the commit instead.
        """
        pipeline = self._pipeline
        if pipeline is not None and pipeline.commit_outstanding:
            logger.warning("Kafka commit outstanding; retrying it before rebuild")
            return
        if pipeline is not None or self._listener is not None:
            self._close_handles(self.config.pipeline.shutdown_timeout_seconds)
        self._build()

    def _build(self) -> None:
        """Init transactions, check the stream, then start a listener at its cursor.

        On failure every handle is closed and unset, so calling it again starts
        clean.
        """
        self._gate()
        try:
            if self._producer is None:
                self._producer = self._producer_factory()
            producer = self._producer
            if producer.transactional:
                try:
                    producer.init_transactions()
                except Exception as exc:
                    raise InitTransactionsError(str(exc)) from exc
            cursor = check_stream(
                self._client, self._store, self._tenure.lease, self._stream.key_range
            )
            if not self._checks_logged:
                self._checks_logged = True
                self._resume_version = (
                    None if cursor is None else cursor.last_consumed_version
                )
                self._log_phase("checks_done")
            cdc = self.config.cdc
            self._listener = FDBMutationListener(
                self._client,
                stream_name=self._stream.name,
                key_range=None,
                cursor=cursor,
                max_record_bytes=cdc.max_record_bytes,
                ack_timeout_seconds=cdc.ack_timeout_seconds,
                proxy_consume_poll_timeout_seconds=(
                    cdc.proxy_consume_poll_timeout_seconds
                ),
                before_ack=self._before_ack,
                before_consume=self._gate,
            )
            self._listener.start()
            self._gate()
        except BaseException:
            self._close_handles(
                0
                if self._tenure.lost.is_set()
                else self.config.pipeline.shutdown_timeout_seconds
            )
            raise
        self._counting_listener = _RecordCountingListener(
            self._listener, self._consumed
        )
        self._pipeline = BridgePipeline(
            self._counting_listener,  # type: ignore[arg-type]
            producer,
            topic=self._stream.topic,
            checkpoint=self._save,
            partition_key=self._stream.name,
            flush_timeout_seconds=self.config.pipeline.flush_timeout_seconds,
            before_ack=self._before_ack,
            clock=self._clock,
            gate=self._gate,
            deadline=lambda: self._progress_at + PROGRESS_DEADLINE_S,
        )

    def _needs_rebuild(self, exc: Exception) -> bool:
        """Whether ``exc`` left state that only a resume from checkpoint clears."""
        producer, listener, pipeline = self._producer, self._listener, self._pipeline
        if producer is None or listener is None or pipeline is None:
            return True
        if isinstance(exc, CDCConsumerClosedError):
            return True
        if producer.closed or producer.fatal or listener.delivery_failed:
            return True
        # A non-fatal txn abort leaves the reply unacknowledged with nothing to
        # commit, so every later poll fails. Checkpoint and ack failures also
        # leave awaiting_ack set, but step() retries those in place.
        return (
            listener.awaiting_ack
            and not pipeline.commit_outstanding
            and isinstance(exc, (KafkaException, BufferError))
        )

    def _block(self, reason: str, exc: Exception) -> TenureOutcome | None:
        """Hold the lease with no handles open, rechecking until the stream resumes.

        Returns:
            None once a recheck builds a fresh pipeline, or the outcome if the
            tenure is released meanwhile.

        Raises:
            TenureLostError: If the tenure is lost or dropped meanwhile.
        """
        since = self._clock.monotonic()
        self._blocked_reason = reason
        self._log_blocked(exc)
        self._close_handles(self.config.pipeline.shutdown_timeout_seconds)
        while True:
            self._clock.wait(self._wake, BLOCKED_RECHECK_S)
            self._gate()
            if self._release_request is not None:
                return self._release(self._release_request[0], failed=False)
            try:
                # Check before building, so a still-blocked stream opens no handles.
                check_stream(
                    self._client,
                    self._store,
                    self._tenure.lease,
                    self._stream.key_range,
                )
                self._build()
            except Exception as recheck:
                action = self._resolve(recheck)
                if action.kind == "release":
                    return self._release(action.reason, failed=True, error=recheck)
                if action.kind == "block":
                    self._blocked_reason = action.reason
                    self._log_blocked(recheck)
                else:
                    logger.warning(
                        "Recheck of blocked stream failed: %s", recheck, exc_info=True
                    )
                continue
            break
        self._blocked_reason = None
        now = self._clock.monotonic()
        self._progress_at = now
        self._failing = False
        log_event(
            "stream_unblocked",
            stream=self._stream.name,
            epoch=self._tenure.lease.epoch,
            blocked_ms=int((now - since) * 1000),
        )
        return None

    def _release(
        self, reason: str, *, failed: bool, error: BaseException | None = None
    ) -> TenureOutcome:
        """Finish the in-flight reply through its save, close, then release.

        Spends the requested deadline, or ``shutdown_timeout_seconds`` from now.

        Raises:
            TenureLostError: If the tenure is lost or the deadline passes before
                the release transaction starts.
        """
        request = self._release_request
        deadline = (
            request[1]
            if request is not None
            else self._clock.monotonic() + self.config.pipeline.shutdown_timeout_seconds
        )
        listener = self._listener
        if listener is not None:
            listener.cancel_pending()
        self._finish_outstanding(deadline)
        self._check_budget(deadline)
        self._close_handles(max(0.0, deadline - self._clock.monotonic()))
        self._check_budget(deadline)
        return release_or_classify(
            self._leases,
            self._tenure.lease,
            reason,
            failed=failed,
            tenure_ms=int((self._clock.monotonic() - self._started) * 1000),
            error=error,
        )

    def _check_budget(self, deadline: float) -> None:
        self._gate()
        if self._clock.monotonic() >= deadline:
            self.signal_lost("budget_overrun")
            raise TenureLostError("budget_overrun")

    def _finish_outstanding(self, deadline: float) -> None:
        """Finish a delivered reply through its save before the producer closes.

        Closing mid-commit aborts a transaction that may still commit, and a
        delivered but unsaved reply replays as duplicates. The ack that follows
        the save always fails once ``cancel_pending()`` has run; the save is the
        durable point and the next leader's resume re-acknowledges it.
        """
        pipeline = self._pipeline
        if pipeline is None:
            return
        while (
            (pipeline.commit_outstanding or pipeline.delivered_unacked)
            and not pipeline.checkpointed
            and self._clock.monotonic() < deadline
        ):
            try:
                pipeline.step()
            except Exception:
                if pipeline.checkpointed:
                    break  # the ack after the save is refused by design
                logger.warning("Finishing the in-flight reply failed", exc_info=True)
                self._clock.wait(
                    self._tenure.lost,
                    min(
                        self.config.pipeline.backoff_base_seconds,
                        max(0.0, deadline - self._clock.monotonic()),
                    ),
                )
        if pipeline.commit_outstanding:
            logger.error("Closing producer mid-commit; the batch will replay")

    def _drop(self) -> TenureOutcome:
        """Stop without acking or releasing; the lease goes stale."""
        reason = self._lost_reason or "lease_lost"
        self.signal_lost(reason)
        self._close_handles(0)
        stream, epoch = self._stream.name, self._tenure.lease.epoch
        if reason == "unreadable":
            log_event(
                "stream_blocked",
                level=logging.ERROR,
                stream=stream,
                reason="unreadable_owner",
                epoch=epoch,
            )
            return TenureOutcome("blocked", "unreadable_owner", failed=False)
        log_event(
            "stream_dropped",
            level=logging.WARNING,
            stream=stream,
            reason=reason,
            epoch=epoch,
        )
        return TenureOutcome("dropped", reason, failed=True)

    def _close_handles(self, producer_timeout: float) -> None:
        """Drop the pipeline, then close and unset the producer and listener.

        Close errors are logged, not raised.
        """
        self._pipeline = None
        self._counting_listener = None
        listener, producer = self._listener, self._producer
        self._listener = self._producer = None
        if producer is not None:
            try:
                producer.close(timeout=producer_timeout)
            except Exception:
                logger.exception("Error closing producer")
        if listener is not None:
            try:
                listener.close()
            except Exception:
                logger.exception("Error closing listener")

    def _log_blocked(self, exc: BaseException) -> None:
        log_event(
            "stream_blocked",
            level=logging.ERROR,
            stream=self._stream.name,
            reason=self._blocked_reason,
            epoch=self._tenure.lease.epoch,
            error=exc,
        )

    def _log_phase(self, event: str) -> None:
        log_event(
            event,
            stream=self._stream.name,
            epoch=self._tenure.lease.epoch,
            resume_version=self._resume_version,
            # Real time: the takeover harness compares it with other processes.
            mono=time.monotonic(),
        )


__all__ = [
    "Bridge",
    "BridgeMetrics",
    "BridgePipeline",
    "Checkpoint",
]
