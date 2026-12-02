"""One row per FAILOVER-SPEC §Error mapping entry the tenure classifies."""

import pytest
from confluent_kafka import KafkaError, KafkaException

from fdb_kafka_bridge.bridge.startup import StartupError
from fdb_kafka_bridge.bridge.tenure import (
    AckRetriesExhaustedError,
    Action,
    InitTransactionsError,
    classify,
)
from fdb_kafka_bridge.cdc.checkpoint import (
    CheckpointError,
    CheckpointFencedError,
    CheckpointFormatError,
    CheckpointOverlapError,
    CheckpointRegressionError,
    CheckpointSinkMismatchError,
    CheckpointStreamMismatchError,
    CheckpointWriteError,
)
from fdb_kafka_bridge.cdc.errors import (
    CDCConsumerClosedError,
    CDCError,
    CDCInvalidCursorError,
    CDCRetryableError,
    CDCTerminalError,
)
from fdb_kafka_bridge.serialization.errors import (
    InputValueError,
    RecordTooLargeError,
    SerializationError,
)


def _size_error() -> KafkaException:
    return KafkaException(KafkaError(KafkaError.MSG_SIZE_TOO_LARGE, "too large"))


def _failed_abort_after_size_error() -> KafkaException:
    abort = KafkaException(KafkaError(KafkaError._TIMED_OUT, "abort timed out"))
    abort.__cause__ = _size_error()
    return abort


@pytest.mark.parametrize(
    ("exc", "action"),
    [
        (StartupError("m", reason="missing_stream"), Action("block", "missing_stream")),
        (
            StartupError("m", reason="stream_id_mismatch"),
            Action("block", "stream_id_mismatch"),
        ),
        (StartupError("m", reason="range_mismatch"), Action("block", "range_mismatch")),
        (StartupError("m", reason="multi_range"), Action("block", "multi_range")),
        (CheckpointSinkMismatchError("s"), Action("block", "sink_mismatch")),
        (CheckpointStreamMismatchError("s"), Action("block", "stream_mismatch")),
        (CheckpointFormatError("f"), Action("block", "checkpoint_format")),
        (CheckpointRegressionError("r"), Action("block", "regression")),
        (CheckpointOverlapError("o"), Action("block", "checkpoint_overlap")),
        (CDCInvalidCursorError("c"), Action("block", "invalid_cursor")),
        (CDCTerminalError("old", code=1007), Action("block", "invalid_cursor")),
        (_size_error(), Action("block", "record_too_large")),
        (_failed_abort_after_size_error(), Action("block", "record_too_large")),
        (
            RecordTooLargeError("big", index=0, record_bytes=10, max_record_bytes=5),
            Action("block", "record_too_large"),
        ),
        (ValueError("bad config"), Action("block", "invalid_config")),
        (CDCTerminalError("foreign", code=2000), Action("check_owner", "")),
        (CheckpointFencedError("taken"), Action("drop", "fenced")),
        (
            KafkaException(KafkaError(KafkaError._FATAL, "fatal", fatal=True)),
            Action("release", "runtime_failure"),
        ),
        (InitTransactionsError("init"), Action("release", "runtime_failure")),
        (AckRetriesExhaustedError("ack"), Action("release", "runtime_failure")),
        (CDCTerminalError("other", code=1234), Action("release", "runtime_failure")),
        (CheckpointWriteError("w"), Action("retry", "")),
        (CheckpointError("permanent fdb code"), Action("retry", "")),
        (CDCRetryableError("overloaded", code=1211), Action("retry", "")),
        (
            KafkaException(KafkaError(KafkaError._TRANSPORT, "down", retriable=True)),
            Action("retry", ""),
        ),
        (SerializationError("bad mutation"), Action("retry", "")),
        (InputValueError("bad key", field="key"), Action("retry", "")),
        (CDCError("sticky"), Action("retry", "")),
        (CDCConsumerClosedError("closed"), Action("retry", "")),
        (TimeoutError("flush"), Action("retry", "")),
        (RuntimeError("producer closed"), Action("retry", "")),
    ],
    ids=lambda v: type(v).__name__ if isinstance(v, BaseException) else str(v),
)
def test_classify(exc: Exception, action: Action) -> None:
    assert classify(exc) == action


def test_ack_retries_exhausted_stays_retryable_for_existing_handlers() -> None:
    assert issubclass(AckRetriesExhaustedError, CDCRetryableError)
