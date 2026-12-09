"""Unit tests for supervisor configuration parsing and BridgeConfig mapping."""

from __future__ import annotations

import math

import pytest

from fdb_kafka_bridge.bridge.config import BridgeConfig
from fdb_kafka_bridge.bridge.stream_spec import StreamSpec
from fdb_kafka_bridge.bridge.supervisor_config import (
    SupervisorConfig,
    bridge_config_for_spec,
    supervisor_from_dict,
)


def _minimal_supervisor_dict(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "fdb": {"api_version": 800, "cluster_file": None},
        "kafka_bootstrap_servers": "localhost:9092",
        "pipeline": {"flush_timeout_seconds": 10.0},
        "shutdown_timeout_seconds": 20.0,
        "streams": [
            {
                "source_id": "src",
                "stream_name": "s1",
                "begin_key": "61",
                "end_key": "62",
                "topic": "t1",
                "cursor_file": "/tmp/c1.json",
                "transactional_id": None,
            }
        ],
    }
    base.update(overrides)
    return base


def test_supervisor_from_dict_success() -> None:
    """Parse a minimal supervisor document into typed config and stream specs."""
    cfg = supervisor_from_dict(_minimal_supervisor_dict())
    assert isinstance(cfg, SupervisorConfig)
    assert cfg.fdb.api_version == 800
    assert cfg.kafka_bootstrap_servers == "localhost:9092"
    assert cfg.pipeline.flush_timeout_seconds == 10.0
    assert cfg.shutdown_timeout_seconds == 20.0
    assert len(cfg.streams) == 1
    spec = cfg.streams[0]
    assert spec.source_id == "src"
    assert spec.stream_name == "s1"
    assert spec.begin_key == b"a"
    assert spec.end_key == b"b"
    assert spec.topic == "t1"
    assert spec.cursor_file == "/tmp/c1.json"


def test_supervisor_from_dict_rejects_unknown_root_keys() -> None:
    with pytest.raises(ValueError, match="Unknown key"):
        supervisor_from_dict({**_minimal_supervisor_dict(), "extra": True})


def test_supervisor_from_dict_rejects_unknown_stream_keys() -> None:
    streams = [
        {
            "source_id": "src",
            "stream_name": "s1",
            "begin_key": "61",
            "end_key": "62",
            "topic": "t1",
            "cursor_file": "/tmp/c1.json",
            "bogus": 1,
        }
    ]
    with pytest.raises(ValueError, match="Unknown key"):
        supervisor_from_dict(_minimal_supervisor_dict(streams=streams))


def test_supervisor_from_dict_rejects_overlapping_streams() -> None:
    streams = [
        {
            "source_id": "src",
            "stream_name": "a",
            "begin_key": "61",
            "end_key": "6d",
            "topic": "t1",
            "cursor_file": "/tmp/a.json",
        },
        {
            "source_id": "src",
            "stream_name": "b",
            "begin_key": "6b",
            "end_key": "7a",
            "topic": "t2",
            "cursor_file": "/tmp/b.json",
        },
    ]
    with pytest.raises(ValueError, match="overlap"):
        supervisor_from_dict(_minimal_supervisor_dict(streams=streams))


def test_bridge_config_for_spec_maps_fields() -> None:
    """bridge_config_for_spec applies shared settings and per-stream CDC/Kafka."""
    cfg = supervisor_from_dict(
        {
            "fdb": {"api_version": 730, "cluster_file": "/tmp/c.cluster"},
            "kafka_bootstrap_servers": "broker:9092",
            "pipeline": {
                "flush_timeout_seconds": 5.0,
                "backoff_base_seconds": 0.05,
                "backoff_max_seconds": 1.0,
                "shutdown_timeout_seconds": 8.0,
            },
            "shutdown_timeout_seconds": 25.0,
            "streams": [
                {
                    "source_id": "src",
                    "stream_name": "my_stream",
                    "begin_key": "616161",
                    "end_key": "626262",
                    "topic": "events",
                    "cursor_file": "/tmp/cursor.json",
                    "transactional_id": "tx-1",
                    "max_record_bytes": 500_000,
                }
            ],
        }
    )
    spec = cfg.streams[0]
    bridge = bridge_config_for_spec(cfg, spec)
    assert isinstance(bridge, BridgeConfig)
    assert bridge.fdb.api_version == 730
    assert bridge.fdb.cluster_file == "/tmp/c.cluster"
    assert bridge.cdc.stream_name == "my_stream"
    assert bridge.cdc.begin_key == b"aaa"
    assert bridge.cdc.end_key == b"bbb"
    assert bridge.cdc.cursor_file == "/tmp/cursor.json"
    assert bridge.cdc.max_record_bytes == 500_000
    assert bridge.kafka.bootstrap_servers == "broker:9092"
    assert bridge.kafka.topic == "events"
    assert bridge.kafka.transactional_id == "tx-1"
    assert bridge.pipeline.flush_timeout_seconds == 5.0
    assert bridge.pipeline.shutdown_timeout_seconds == 25.0


def test_bridge_config_for_spec_accepts_stream_not_in_cfg() -> None:
    """Mapping uses the supplied spec even if it is not listed in cfg.streams."""
    cfg = supervisor_from_dict(_minimal_supervisor_dict())
    other = StreamSpec(
        source_id="other",
        stream_name="s2",
        begin_key=b"x",
        end_key=b"y",
        topic="t2",
        cursor_file="/tmp/c2.json",
    )
    bridge = bridge_config_for_spec(cfg, other)
    assert bridge.cdc.stream_name == "s2"
    assert bridge.kafka.topic == "t2"


def test_supervisor_shutdown_timeout_must_be_positive() -> None:
    with pytest.raises(ValueError, match="shutdown_timeout_seconds"):
        supervisor_from_dict(_minimal_supervisor_dict(shutdown_timeout_seconds=0))


def test_supervisor_shutdown_timeout_must_be_finite() -> None:
    with pytest.raises(ValueError, match="shutdown_timeout_seconds"):
        supervisor_from_dict(
            _minimal_supervisor_dict(shutdown_timeout_seconds=math.inf)
        )
