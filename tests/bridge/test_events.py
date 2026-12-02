import enum
import logging

import pytest

from fdb_kafka_bridge.bridge.events import EVENT_LOGGER, log_event


class _Kind(enum.Enum):
    SHUTDOWN = "shutdown"


def _one(caplog: pytest.LogCaptureFixture) -> logging.LogRecord:
    (record,) = [r for r in caplog.records if r.name == EVENT_LOGGER.name]
    return record


def test_message_is_the_event_name_then_fields_in_call_order(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.INFO, logger=EVENT_LOGGER.name):
        log_event("stream_blocked", stream=b"orders", reason="sink_mismatch", epoch=7)
    record = _one(caplog)
    assert record.getMessage() == (
        "stream_blocked stream=orders reason=sink_mismatch epoch=7"
    )
    assert record.levelno == logging.INFO
    assert record.event == "stream_blocked"  # type: ignore[attr-defined]
    assert record.fields == {  # type: ignore[attr-defined]
        "stream": "orders",
        "reason": "sink_mismatch",
        "epoch": "7",
    }


@pytest.mark.parametrize(
    ("value", "text"),
    [
        (b"orders", "orders"),
        (b"two words", "0x74776f20776f726473"),
        (b"a=b", "0x613d62"),
        (b"\xff\x00", "0xff00"),
        (b"", "0x"),
        ("two words", '"two words"'),
        ('say "hi"', '"say \\"hi\\""'),
        ("k=v", '"k=v"'),
        ("", '""'),
        ("tab\there", '"tab\\there"'),
        ("café", "café"),
        (True, "true"),
        (False, "false"),
        (None, "none"),
        (42, "42"),
        (1.23456, "1.235"),
        (_Kind.SHUTDOWN, "shutdown"),
        (ValueError("bad thing"), '"ValueError: bad thing"'),
        ([1, 2], '"[1, 2]"'),
    ],
)
def test_values_are_formatted_space_free_or_quoted(
    caplog: pytest.LogCaptureFixture, value: object, text: str
) -> None:
    with caplog.at_level(logging.INFO, logger=EVENT_LOGGER.name):
        log_event("pod_exit", v=value)
    assert _one(caplog).getMessage() == f"pod_exit v={text}"


def test_fields_may_shadow_log_record_attributes(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.INFO, logger=EVENT_LOGGER.name):
        log_event(
            "pod_thread_died",
            thread="renew",
            name="x",
            process=1,
            module="m",
            level=logging.ERROR,
        )
    record = _one(caplog)
    assert record.levelno == logging.ERROR
    assert record.getMessage() == (
        "pod_thread_died thread=renew name=x process=1 module=m"
    )


def test_percent_signs_are_not_interpolated(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.INFO, logger=EVENT_LOGGER.name):
        log_event("stream_dropped", stream=b"100%s")
    assert _one(caplog).getMessage() == "stream_dropped stream=100%s"


def test_exc_info_is_attached(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO, logger=EVENT_LOGGER.name):
        try:
            raise RuntimeError("boom")
        except RuntimeError:
            log_event("pod_thread_died", level=logging.ERROR, exc_info=True)
    assert _one(caplog).exc_info is not None


def test_unknown_event_names_are_rejected() -> None:
    with pytest.raises(ValueError, match="stream_blokced"):
        log_event("stream_blokced")
