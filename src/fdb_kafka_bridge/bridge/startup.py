"""Pod-start overlap guard and registration, and the per-tenure stream checks.

The guard and registration run once per pod, before any claim. ``check_stream`` runs
on every take, after the claim commits, and never registers or writes: a failed
check blocks the stream instead of stopping the pod.
"""

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from fdb_kafka_bridge.cdc.checkpoint import (
    CheckpointCursor,
    CheckpointStore,
    KeyRange,
    check_overlap,
    checkpoint_key_range,
)
from fdb_kafka_bridge.cdc.client import FDBClient
from fdb_kafka_bridge.cdc.lease import Lease

logger = logging.getLogger(__name__)


class StartupError(ValueError):
    """A stream check failed; operator action is needed before it can run.

    Attributes:
        reason: ``stream_blocked`` reason: ``missing_stream``, ``multi_range``,
            ``range_mismatch`` or ``stream_id_mismatch``.
    """

    def __init__(self, message: str, *, reason: str) -> None:
        """Store the message and the block reason."""
        super().__init__(message)
        self.reason = reason


@dataclass(frozen=True)
class StreamSpec:
    """One configured stream.

    Attributes:
        name: Raw CDC stream name; also the lease and checkpoint key.
        topic: Destination Kafka topic.
        key_range: Configured capture range, or None to require an existing
            registration.
    """

    name: bytes
    topic: str
    key_range: KeyRange | None


def _find(streams: Sequence[Any], name: bytes) -> Any | None:
    return next((s for s in streams if s.name == name), None)


def captured_ranges(
    registered: Sequence[Any], specs: Sequence[StreamSpec]
) -> list[KeyRange]:
    """Return every range CDC captures, or will capture, for the configured streams.

    A registered stream contributes its registered range, a missing one its
    configured range. A multi-range registration is skipped: it cannot be read here
    and blocks after its claim, so nothing consumes it.

    Args:
        registered: ``list_cdc_streams()`` result.
        specs: Configured streams.

    Returns:
        Captured half-open ranges.
    """
    captured: list[KeyRange] = []
    for spec in specs:
        stream = _find(registered, spec.name)
        if stream is None:
            if spec.key_range is not None:
                captured.append(spec.key_range)
            continue
        try:
            captured.extend(stream_ranges(stream))
        except StartupError:
            logger.warning(
                "Stream %r is not single-range; skipping its guard", spec.name
            )
    return captured


def prepare_pod(
    client: FDBClient, path: tuple[str, ...], specs: Sequence[StreamSpec]
) -> list[KeyRange]:
    """Refuse to start when the checkpoint store would sit inside a captured range.

    Runs once at pod start, before the store exists, so it checks the store path's
    range directly.

    Args:
        client: Open FDB client.
        path: Checkpoint store path.
        specs: Every configured stream.

    Returns:
        The captured ranges, for ``CheckpointStore.open(forbidden_ranges=...)``.

    Raises:
        CheckpointOverlapError: If store writes would be captured by CDC.
    """
    captured = captured_ranges(client.list_cdc_streams(), specs)
    check_overlap(checkpoint_key_range(path), captured)
    return captured


def register_streams(client: FDBClient, specs: Sequence[StreamSpec]) -> None:
    """Register each configured stream that is missing and has a range.

    Same-name, same-range registration is idempotent, so pods racing here agree on
    one stream ID.

    Args:
        client: Open FDB client.
        specs: Every configured stream.

    Raises:
        CDCRangeConflictError: If a stream appeared meanwhile with another range.
        Exception: Whatever listing or registering raised.
    """
    registered = client.list_cdc_streams()
    for spec in specs:
        if spec.key_range is not None and _find(registered, spec.name) is None:
            client.register_cdc_stream(spec.name, *spec.key_range)


def check_stream(
    client: FDBClient,
    store: CheckpointStore,
    lease: Lease,
    key_range: KeyRange | None,
) -> CheckpointCursor | None:
    """Validate a claimed stream and load its resume cursor under ``lease``.

    Precondition: ``lease`` has been claimed. Never registers or writes.

    Args:
        client: Open FDB client.
        store: Open checkpoint store.
        lease: The tenure's lease.
        key_range: Configured capture range, if any.

    Returns:
        The resume cursor, or None to start from the stream's ``min_version``.

    Raises:
        StartupError: If the stream is missing, multi-range, registered over
            another range, or the checkpoint names another registration.
        CheckpointError: If the fenced load fails (fenced, sink mismatch, format).
        CDCInvalidCursorError: If FDB rejects the resume cursor.
    """
    name = lease.stream_name
    stream = _find(client.list_cdc_streams(), name)
    if stream is None:
        raise StartupError(
            f"Stream {name!r} is not registered", reason="missing_stream"
        )
    captured = stream_ranges(stream)
    if key_range is not None and captured != [key_range]:
        raise StartupError(
            "Configured range differs from registered stream", reason="range_mismatch"
        )
    cursor = store.load(name, lease)
    if cursor is None:
        logger.warning("No checkpoint for %r; using cluster min_version", name)
        return None
    if cursor.stream_id != stream.stream_id:
        raise StartupError(
            "Checkpoint belongs to another stream registration",
            reason="stream_id_mismatch",
        )
    client.validate_resume_cursor(name, cursor)
    return cursor


def stream_ranges(stream: Any) -> list[KeyRange]:
    """Extract captured ranges from the pinned single-range CDC binding.

    Args:
        stream: Native CdcStreamInfo.

    Returns:
        List of half-open ranges.

    Raises:
        StartupError: If the stream has more than one range.
    """
    try:
        return [(stream.begin_key, stream.end_key)]
    except ValueError as exc:
        raise StartupError(
            "Bridge requires a single-range CDC stream", reason="multi_range"
        ) from exc
