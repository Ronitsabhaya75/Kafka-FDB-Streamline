"""Supervisor-level configuration parsing and per-stream BridgeConfig mapping."""

from __future__ import annotations

import math
from dataclasses import dataclass, fields
from typing import Any

from fdb_kafka_bridge.bridge.config import (
    BridgeConfig,
    FDBConfig,
    PipelineConfig,
    _parse_key,
    _reject_unknown_keys,
    from_dict,
)
from fdb_kafka_bridge.bridge.stream_spec import StreamSpec, validate_stream_specs


@dataclass(frozen=True, slots=True)
class SupervisorConfig:
    """Declarative configuration for a multi-stream bridge supervisor."""

    fdb: FDBConfig
    kafka_bootstrap_servers: str
    pipeline: PipelineConfig
    streams: tuple[StreamSpec, ...]
    shutdown_timeout_seconds: float = 20.0


def _parse_positive_float(name: str, value: Any, default: float) -> float:
    """Parse a positive finite float configuration value."""
    if value is None:
        value = default
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a positive number")
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be finite and positive")
    return float(value)


def _parse_stream_entry(entry: Any) -> StreamSpec:
    """Parse one stream dictionary into a :class:`StreamSpec`."""
    if not isinstance(entry, dict):
        raise TypeError("Each entry in 'streams' must be a dictionary")
    _reject_unknown_keys("streams[]", entry, StreamSpec)

    source_id = entry.get("source_id", "")
    stream_name = entry.get("stream_name", "")
    topic = entry.get("topic", "")
    if not isinstance(source_id, str):
        raise TypeError("streams[].source_id must be a string")
    if not isinstance(stream_name, str):
        raise TypeError("streams[].stream_name must be a string")
    if not isinstance(topic, str):
        raise TypeError("streams[].topic must be a string")

    begin_key = _parse_key(entry.get("begin_key", ""), "begin_key")
    end_key = _parse_key(entry.get("end_key", ""), "end_key")

    cursor_file = entry.get("cursor_file")
    if cursor_file is not None and not isinstance(cursor_file, str):
        raise TypeError("streams[].cursor_file must be a string or None")

    checkpoint_path = entry.get("checkpoint_path")
    if checkpoint_path is not None:
        if (
            not isinstance(checkpoint_path, (list, tuple))
            or not checkpoint_path
            or any(not isinstance(p, str) or not p for p in checkpoint_path)
        ):
            raise ValueError(
                "streams[].checkpoint_path must be non-empty path components"
            )
        checkpoint_path = tuple(checkpoint_path)
        if cursor_file is not None:
            raise ValueError("Choose cursor_file or checkpoint_path, not both")

    transactional_id = entry.get("transactional_id")
    if transactional_id is not None:
        if not isinstance(transactional_id, str):
            raise TypeError("streams[].transactional_id must be a string or None")
        if not transactional_id.strip():
            raise ValueError("streams[].transactional_id must be a non-empty string")

    max_record_bytes = entry.get("max_record_bytes")
    if max_record_bytes is not None:
        if not isinstance(max_record_bytes, int) or isinstance(max_record_bytes, bool):
            raise TypeError("streams[].max_record_bytes must be an integer or None")
        if max_record_bytes < 1:
            raise ValueError("streams[].max_record_bytes must be positive")

    return StreamSpec(
        source_id=source_id,
        stream_name=stream_name,
        begin_key=begin_key,
        end_key=end_key,
        topic=topic,
        cursor_file=cursor_file,
        checkpoint_path=checkpoint_path,
        transactional_id=transactional_id,
        max_record_bytes=max_record_bytes,
    )


def supervisor_from_dict(data: dict[str, Any]) -> SupervisorConfig:
    """Parse a supervisor configuration dictionary.

    Args:
        data: Nested dictionary with shared FDB, Kafka, pipeline settings and
            a ``streams`` list of per-stream specifications.

    Returns:
        Validated :class:`SupervisorConfig` with stream specs cross-checked.

    Raises:
        TypeError: If ``data`` or a nested section has an invalid type.
        ValueError: On unknown keys, invalid numeric settings, or stream
            validation failures including overlapping key ranges.
    """
    if not isinstance(data, dict):
        raise TypeError(
            f"Configuration must be a dictionary, got {type(data).__name__}"
        )

    known_root = {f.name for f in fields(SupervisorConfig)}
    unknown = sorted(set(data) - known_root)
    if unknown:
        raise ValueError(f"Unknown key(s) in '<root>': {', '.join(unknown)}")

    shared = from_dict(
        {
            "fdb": data.get("fdb", {}),
            "pipeline": data.get("pipeline", {}),
            "cdc": {"stream_name": "s"},
        }
    )

    bootstrap = data.get("kafka_bootstrap_servers", "localhost:9092")
    if not isinstance(bootstrap, str) or not bootstrap.strip():
        raise ValueError("kafka_bootstrap_servers must be a non-empty string")

    shutdown_timeout = _parse_positive_float(
        "shutdown_timeout_seconds",
        data.get("shutdown_timeout_seconds"),
        20.0,
    )

    raw_streams = data.get("streams", ())
    if not isinstance(raw_streams, (list, tuple)):
        raise TypeError("streams must be a list")
    streams = tuple(_parse_stream_entry(entry) for entry in raw_streams)
    validate_stream_specs(streams)

    return SupervisorConfig(
        fdb=shared.fdb,
        kafka_bootstrap_servers=bootstrap,
        pipeline=shared.pipeline,
        streams=streams,
        shutdown_timeout_seconds=shutdown_timeout,
    )


def bridge_config_for_spec(
    supervisor: SupervisorConfig, spec: StreamSpec
) -> BridgeConfig:
    """Build an isolated :class:`BridgeConfig` for one stream specification.

    Shared FDB and pipeline settings come from the supervisor; per-stream CDC
    and Kafka topic settings come from ``spec``. The supervisor-level
    ``shutdown_timeout_seconds`` becomes each bridge's
    ``pipeline.shutdown_timeout_seconds`` so worker stop budgets match the
    global supervisor deadline.

    Args:
        supervisor: Parsed supervisor configuration supplying shared defaults.
        spec: Stream specification whose CDC and Kafka fields are mapped in.

    Returns:
        Validated bridge configuration suitable for constructing a worker
        :class:`~fdb_kafka_bridge.bridge.pipeline.Bridge`.
    """
    cdc: dict[str, Any] = {
        "stream_name": spec.stream_name,
        "begin_key": spec.begin_key.hex(),
        "end_key": spec.end_key.hex(),
    }
    if spec.cursor_file is not None:
        cdc["cursor_file"] = spec.cursor_file
    if spec.checkpoint_path is not None:
        cdc["checkpoint_path"] = list(spec.checkpoint_path)
    if spec.max_record_bytes is not None:
        cdc["max_record_bytes"] = spec.max_record_bytes

    kafka: dict[str, Any] = {
        "bootstrap_servers": supervisor.kafka_bootstrap_servers,
        "topic": spec.topic,
    }
    if spec.transactional_id is not None:
        kafka["transactional_id"] = spec.transactional_id

    pipeline = {
        "flush_timeout_seconds": supervisor.pipeline.flush_timeout_seconds,
        "backoff_base_seconds": supervisor.pipeline.backoff_base_seconds,
        "backoff_max_seconds": supervisor.pipeline.backoff_max_seconds,
        "shutdown_timeout_seconds": supervisor.shutdown_timeout_seconds,
    }

    fdb_dict: dict[str, Any] = {"api_version": supervisor.fdb.api_version}
    if supervisor.fdb.cluster_file is not None:
        fdb_dict["cluster_file"] = supervisor.fdb.cluster_file

    return from_dict(
        {
            "fdb": fdb_dict,
            "cdc": cdc,
            "kafka": kafka,
            "pipeline": pipeline,
        }
    )
