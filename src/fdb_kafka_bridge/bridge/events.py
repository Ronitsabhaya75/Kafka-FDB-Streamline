"""Operator-facing log events: one line per event, ``name key=value ...``.

Alerts and the takeover harness parse these lines, so the format is a contract: the
first token is the event name, then ``key=value`` pairs in call order. A value never
contains an unquoted space, ``=`` or ``"``: strings that would are JSON-quoted and
bytes that would are printed as ``0x`` hex. The same formatted values are attached to
the record as ``record.event`` and ``record.fields`` for structured handlers.
"""

import enum
import json
import logging

EVENT_LOGGER = logging.getLogger("fdb_kafka_bridge.events")

EVENTS: frozenset[str] = frozenset(
    {
        "pod_start",
        "pod_exit",
        "pod_thread_died",
        "stream_register_failed",
        "claim_start",
        "claim_commit",
        "checks_done",
        "first_consume",
        "stream_blocked",
        "stream_unblocked",
        "stream_dropped",
        "stream_released",
        "stream_failing",
        "stream_unowned",
        "renew_stats",
        "renew_late",
    }
)

_UNSAFE = frozenset(' ="')


def _bare(text: str) -> bool:
    return bool(text) and text.isprintable() and not _UNSAFE.intersection(text)


def _fmt_str(text: str) -> str:
    return text if _bare(text) else json.dumps(text, ensure_ascii=False)


def format_value(value: object) -> str:
    """Render one field value for an event line.

    Args:
        value: Field value of any type.

    Returns:
        A token free of unquoted spaces, ``=`` and ``"``.
    """
    if isinstance(value, enum.Enum):
        value = value.value
    if isinstance(value, bytes):
        try:
            text = value.decode("utf-8")
        except UnicodeDecodeError:
            return "0x" + value.hex()
        return text if _bare(text) else "0x" + value.hex()
    if isinstance(value, bool):
        return "true" if value else "false"
    if value is None:
        return "none"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return f"{value:.3f}"
    if isinstance(value, BaseException):
        return json.dumps(f"{type(value).__name__}: {value}", ensure_ascii=False)
    return _fmt_str(value if isinstance(value, str) else str(value))


def log_event(
    event: str,
    /,
    *,
    level: int = logging.INFO,
    exc_info: bool | BaseException = False,
    **fields: object,
) -> None:
    """Log one operator event.

    Args:
        event: Registered event name (see ``EVENTS``).
        level: Logging level.
        exc_info: Attach the exception being handled, or this exception.
        **fields: Event fields, logged in call order.

    Raises:
        ValueError: If ``event`` is not a registered event name.
    """
    if event not in EVENTS:
        raise ValueError(f"unknown log event {event!r}")
    formatted = {key: format_value(value) for key, value in fields.items()}
    message = " ".join([event, *(f"{k}={v}" for k, v in formatted.items())])
    # Nested: flat extra keys such as ``thread`` or ``name`` collide with LogRecord.
    EVENT_LOGGER.log(
        level,
        "%s",
        message,
        extra={"event": event, "fields": formatted},
        exc_info=exc_info,
    )
