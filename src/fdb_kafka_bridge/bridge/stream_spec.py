"""Typed stream identity and multi-stream validation for the Kafka Bridge supervisor."""

from __future__ import annotations

import os
from collections.abc import Sequence
from dataclasses import dataclass

StreamKey = tuple[str, str]


@dataclass(frozen=True, slots=True)
class StreamSpec:
    """Declarative specification for one CDC stream within a multi-stream bridge."""

    source_id: str
    stream_name: str
    begin_key: bytes
    end_key: bytes
    topic: str
    cursor_file: str | None = None
    checkpoint_path: tuple[str, ...] | None = None
    transactional_id: str | None = None
    max_record_bytes: int | None = None


def stream_key(spec: StreamSpec) -> StreamKey:
    """Return the canonical identity tuple for a stream specification."""
    return (spec.source_id, spec.stream_name)


def _require_non_empty(field_name: str, value: str) -> None:
    if not value.strip():
        raise ValueError(f"{field_name} must be non-empty")


def _ranges_overlap(a: StreamSpec, b: StreamSpec) -> bool:
    return a.begin_key < b.end_key and b.begin_key < a.end_key


def validate_stream_spec(spec: StreamSpec) -> None:
    """Validate a single stream specification.

    Raises:
        ValueError: If any field violates stream identity or range rules.
    """
    _require_non_empty("source_id", spec.source_id)
    _require_non_empty("stream_name", spec.stream_name)
    _require_non_empty("topic", spec.topic)

    has_cursor = spec.cursor_file is not None and spec.cursor_file.strip() != ""
    has_checkpoint = spec.checkpoint_path is not None and len(spec.checkpoint_path) > 0

    if has_cursor and has_checkpoint:
        raise ValueError(
            "Exactly one of cursor_file or checkpoint_path is required; not both"
        )
    if not has_cursor and not has_checkpoint:
        raise ValueError("Exactly one of cursor_file or checkpoint_path is required")

    if spec.begin_key >= spec.end_key:
        raise ValueError(
            "begin_key must be less than end_key for half-open range "
            f"[begin_key, end_key); got begin_key={spec.begin_key!r}, "
            f"end_key={spec.end_key!r}"
        )


def validate_stream_specs(specs: Sequence[StreamSpec]) -> None:
    """Validate a collection of stream specifications for cross-stream conflicts.

    Key ranges and ``cursor_file`` paths are checked across all specs regardless
    of ``source_id``: one supervisor drives a single FDB cluster, so
    ``source_id`` is a label and cannot isolate two streams over the same keys.

    Raises:
        ValueError: On per-spec validation failure or duplicate identity, names,
            transactional IDs, normalized cursor file paths, or overlapping key
            ranges.
    """
    for spec in specs:
        validate_stream_spec(spec)

    seen_keys: dict[StreamKey, StreamSpec] = {}
    seen_stream_names: dict[str, StreamSpec] = {}
    seen_transactional_ids: dict[str, StreamSpec] = {}
    seen_cursor_files: dict[str, StreamSpec] = {}

    for spec in specs:
        key = stream_key(spec)
        if key in seen_keys:
            other = seen_keys[key]
            raise ValueError(
                f"duplicate stream identity {key!r}: "
                f"conflicts with stream_name={other.stream_name!r} "
                f"and topic={other.topic!r}"
            )
        seen_keys[key] = spec

        if spec.stream_name in seen_stream_names:
            other = seen_stream_names[spec.stream_name]
            raise ValueError(
                f"stream_name {spec.stream_name!r} is not unique: "
                f"used by source_id={other.source_id!r} and "
                f"source_id={spec.source_id!r}"
            )
        seen_stream_names[spec.stream_name] = spec

        if spec.transactional_id is not None:
            tx_id = spec.transactional_id
            if tx_id in seen_transactional_ids:
                other = seen_transactional_ids[tx_id]
                raise ValueError(
                    f"transactional_id {tx_id!r} is not unique: "
                    f"used by stream_name={other.stream_name!r} and "
                    f"stream_name={spec.stream_name!r}"
                )
            seen_transactional_ids[tx_id] = spec

        if spec.cursor_file is not None and spec.cursor_file.strip():
            # Workers share the "<path>.tmp" staging file, so equal paths would
            # race on the atomic replace and clobber each other's cursor.
            cursor_path = os.path.abspath(spec.cursor_file)
            if cursor_path in seen_cursor_files:
                other = seen_cursor_files[cursor_path]
                raise ValueError(
                    f"cursor_file {cursor_path!r} is not unique: "
                    f"used by stream_name={other.stream_name!r} and "
                    f"stream_name={spec.stream_name!r}"
                )
            seen_cursor_files[cursor_path] = spec

    for i, a in enumerate(specs):
        for b in specs[i + 1 :]:
            if _ranges_overlap(a, b):
                raise ValueError(
                    f"overlapping key ranges across specs: "
                    f"source_id={a.source_id!r} stream_name={a.stream_name!r} "
                    f"[{a.begin_key!r}, {a.end_key!r}) and "
                    f"source_id={b.source_id!r} stream_name={b.stream_name!r} "
                    f"[{b.begin_key!r}, {b.end_key!r})"
                )
