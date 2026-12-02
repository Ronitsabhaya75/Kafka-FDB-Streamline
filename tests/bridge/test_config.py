"""Unit tests for Bridge declarative configuration parsing and validation."""

from __future__ import annotations

import socket

import pytest

from fdb_kafka_bridge.bridge.config import (
    BridgeConfig,
    CDCConfig,
    FDBConfig,
    KafkaConfig,
    PipelineConfig,
    from_dict,
)
from fdb_kafka_bridge.kafka import (
    DEFAULT_MESSAGE_MAX_BYTES,
    KAFKA_MESSAGE_OVERHEAD_BYTES,
)

_CDC = {"stream_name": "s", "checkpoint_path": ["c"]}


def test_default_config() -> None:
    """Verify default configurations have expected baseline settings."""
    cfg = BridgeConfig()
    assert cfg.fdb.api_version == 800
    assert cfg.fdb.cluster_file is None
    assert cfg.cdc.stream_name == ""
    assert cfg.cdc.begin_key == b""
    assert cfg.cdc.end_key == b""
    assert cfg.cdc.max_record_bytes is None
    assert cfg.cdc.checkpoint_path == ()
    assert cfg.kafka.bootstrap_servers == "localhost:9092"
    assert cfg.kafka.topic == "fdb-cdc"
    assert cfg.pipeline.flush_timeout_seconds == 5.0
    assert cfg.pipeline.backoff_base_seconds == 0.1
    assert cfg.pipeline.backoff_max_seconds == 2.0
    assert cfg.pipeline.shutdown_timeout_seconds == 15.0
    assert cfg.pod.name == socket.gethostname()


def test_from_dict_minimal() -> None:
    """Verify from_dict with only stream_name returns default configuration."""
    cfg = from_dict({"cdc": {**_CDC, "stream_name": "s"}})
    assert isinstance(cfg, BridgeConfig)
    assert isinstance(cfg.fdb, FDBConfig)
    assert isinstance(cfg.cdc, CDCConfig)
    assert isinstance(cfg.kafka, KafkaConfig)
    assert isinstance(cfg.pipeline, PipelineConfig)
    assert cfg.fdb.api_version == 800
    assert cfg.cdc.stream_name == "s"
    assert cfg.kafka.topic == "fdb-cdc"


def test_from_dict_custom_and_hex_keys() -> None:
    """Verify from_dict parses nested values and hex keys properly."""
    raw = {
        "fdb": {
            "api_version": 730,
            "cluster_file": "/tmp/test.cluster",
        },
        "cdc": {
            "stream_name": "test_stream",
            "begin_key": "616161",  # 'aaa' in hex
            "end_key": "626262",  # 'bbb' in hex
            "max_record_bytes": 500_000,
            "checkpoint_path": ["app", "checkpoints"],
        },
        "kafka": {
            "bootstrap_servers": "broker:9092",
            "topic": "events",
        },
        "pipeline": {
            "flush_timeout_seconds": 5.0,
            "backoff_base_seconds": 0.05,
            "backoff_max_seconds": 1.0,
            "shutdown_timeout_seconds": 8.0,
        },
    }
    cfg = from_dict(raw)
    assert cfg.fdb.api_version == 730
    assert cfg.fdb.cluster_file == "/tmp/test.cluster"
    assert cfg.cdc.stream_name == "test_stream"
    assert cfg.cdc.begin_key == b"aaa"
    assert cfg.cdc.end_key == b"bbb"
    assert cfg.cdc.max_record_bytes == 500_000
    assert cfg.cdc.checkpoint_path == ("app", "checkpoints")
    assert cfg.kafka.bootstrap_servers == "broker:9092"
    assert cfg.kafka.topic == "events"
    assert cfg.pipeline.flush_timeout_seconds == 5.0
    assert cfg.pipeline.backoff_base_seconds == 0.05
    assert cfg.pipeline.backoff_max_seconds == 1.0
    assert cfg.pipeline.shutdown_timeout_seconds == 8.0


def test_from_dict_raw_bytes_keys() -> None:
    """Verify from_dict handles raw bytes for begin_key and end_key."""
    raw = {
        "cdc": {
            **_CDC,
            "begin_key": b"\x01\x02",
            "end_key": b"\x01\x03",
        }
    }
    cfg = from_dict(raw)
    assert cfg.cdc.begin_key == b"\x01\x02"
    assert cfg.cdc.end_key == b"\x01\x03"


def test_from_dict_invalid_root_type() -> None:
    """Verify non-dictionary input raises TypeError."""
    with pytest.raises(TypeError, match="Configuration must be a dictionary"):
        from_dict("not-a-dict")  # type: ignore[arg-type]


def test_from_dict_invalid_section_type() -> None:
    """Verify non-dictionary section raises TypeError."""
    with pytest.raises(TypeError, match="The 'fdb' section must be a dictionary"):
        from_dict({"fdb": "not-a-dict"})


def test_from_dict_invalid_stream_name_type() -> None:
    """Verify non-string stream name raises TypeError."""
    with pytest.raises(TypeError, match="cdc.stream_name must be a string"):
        from_dict({"cdc": {"stream_name": 12345}})


def test_from_dict_invalid_hex_keys() -> None:
    """Verify invalid hex string in key range raises ValueError."""
    with pytest.raises(ValueError, match="not a valid hex string"):
        from_dict(
            {"cdc": {"stream_name": "s", "begin_key": "invalid-hex", "end_key": "61"}}
        )


def test_from_dict_one_sided_range() -> None:
    """Verify one-sided key range raises ValueError."""
    with pytest.raises(ValueError, match="both be specified or both omitted"):
        from_dict({"cdc": {"stream_name": "s", "begin_key": "6161", "end_key": ""}})

    with pytest.raises(ValueError, match="both be specified or both omitted"):
        from_dict({"cdc": {"stream_name": "s", "begin_key": "", "end_key": "6161"}})


def test_from_dict_invalid_key_type() -> None:
    """Verify non-hex/bytes key raises TypeError."""
    with pytest.raises(TypeError, match="must be a hex string or bytes"):
        from_dict({"cdc": {"stream_name": "s", "begin_key": 123, "end_key": 456}})


@pytest.mark.parametrize("value", [10, 10.0, 30.0])
def test_flush_timeout_at_or_above_the_progress_deadline_rejected(
    value: float,
) -> None:
    with pytest.raises(ValueError) as error:
        from_dict({"cdc": _CDC, "pipeline": {"flush_timeout_seconds": value}})
    message = str(error.value)
    assert "pipeline.flush_timeout_seconds" in message
    assert f"({float(value)})" in message and "(10.0)" in message


def test_flush_timeout_just_below_the_progress_deadline_accepted() -> None:
    cfg = from_dict({"cdc": _CDC, "pipeline": {"flush_timeout_seconds": 9.5}})
    assert cfg.pipeline.flush_timeout_seconds == 9.5


def test_from_dict_invalid_numeric_values() -> None:
    """Verify non-positive or invalid numeric values raise errors."""
    with pytest.raises(ValueError, match="fdb.api_version must be positive"):
        from_dict({"cdc": _CDC, "fdb": {"api_version": 0}})

    with pytest.raises(ValueError, match="cdc.max_record_bytes must be positive"):
        from_dict({"cdc": {**_CDC, "max_record_bytes": -10}})

    with pytest.raises(
        ValueError, match="pipeline.flush_timeout_seconds must be a positive number"
    ):
        from_dict({"cdc": _CDC, "pipeline": {"flush_timeout_seconds": 0}})

    with pytest.raises(ValueError, match="kafka.topic must be a non-empty string"):
        from_dict({"cdc": _CDC, "kafka": {"topic": "   "}})


@pytest.mark.parametrize("name", ["", "   ", "\t\n"])
def test_from_dict_rejects_blank_stream_name(name: str) -> None:
    """Verify an empty or whitespace-only stream name is rejected."""
    with pytest.raises(ValueError, match="cdc.stream_name must be a non-empty"):
        from_dict({"cdc": {"stream_name": name}})


def test_from_dict_missing_stream_name_rejected() -> None:
    """Verify omitting stream_name is rejected rather than defaulting to ''."""
    with pytest.raises(ValueError, match="cdc.stream_name must be a non-empty"):
        from_dict({"cdc": {}})


@pytest.mark.parametrize(
    ("raw", "where"),
    [
        ({"cdc": {"stream_name": "s"}, "kafak": {}}, "<root>"),
        ({"cdc": {"stream_name": "s"}, "fdb": {"apiversion": 800}}, "fdb"),
        ({"cdc": {"stream_name": "s", "cursor": "/tmp/c"}}, "cdc"),
        ({"cdc": {"stream_name": "s"}, "kafka": {"topics": "t"}}, "kafka"),
        (
            {"cdc": {"stream_name": "s"}, "pipeline": {"flush_timeout": 1.0}},
            "pipeline",
        ),
    ],
)
def test_from_dict_rejects_unknown_keys(raw: dict[str, object], where: str) -> None:
    """Verify a typo'd key at any level fails instead of silently defaulting."""
    with pytest.raises(ValueError, match=f"Unknown key.*{where}"):
        from_dict(raw)


@pytest.mark.parametrize(
    ("begin", "end"), [("6262", "6161"), ("6161", "6161"), ("616162", "6161")]
)
def test_from_dict_rejects_inverted_or_empty_range(begin: str, end: str) -> None:
    """Verify begin_key must sort strictly before end_key."""
    with pytest.raises(ValueError, match="begin_key must be less than"):
        from_dict({"cdc": {"stream_name": "s", "begin_key": begin, "end_key": end}})


@pytest.mark.parametrize("value", ["x", "", None, 7])
def test_transactional_id_is_a_config_error(value: object) -> None:
    """Verify any kafka.transactional_id, even None, names its replacement."""
    with pytest.raises(ValueError, match="transactional_id_prefix"):
        from_dict({"cdc": _CDC, "kafka": {"transactional_id": value}})


@pytest.mark.parametrize("value", ["/tmp/cursor.json", "", None])
def test_cursor_file_is_a_config_error_naming_the_migration(value: object) -> None:
    """Verify cdc.cursor_file wins over other checks and says what replays."""
    with pytest.raises(ValueError, match="cursor_file was removed.*min_version"):
        from_dict({"cdc": {"stream_name": "s", "cursor_file": value}})


@pytest.mark.parametrize(
    "cdc", [{"stream_name": "s"}, {**_CDC, "checkpoint_path": None}]
)
def test_checkpoint_path_is_required(cdc: dict[str, object]) -> None:
    """Verify leases and cursors need an FDB checkpoint path."""
    with pytest.raises(ValueError, match="cdc.checkpoint_path is required"):
        from_dict({"cdc": cdc})


def test_pod_name_defaults_to_the_host_name(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify an omitted or null pod.name resolves to the host name."""
    monkeypatch.setattr(socket, "gethostname", lambda: "host-1")
    assert from_dict({"cdc": _CDC}).pod.name == "host-1"
    assert from_dict({"cdc": _CDC, "pod": {"name": None}}).pod.name == "host-1"
    assert from_dict({"cdc": _CDC, "pod": {"name": "pod-a"}}).pod.name == "pod-a"


@pytest.mark.parametrize(
    ("pod", "error", "match"),
    [
        ({"name": "  "}, ValueError, "pod.name must be a non-empty string"),
        ({"name": 7}, TypeError, "pod.name must be a string"),
        ({"nmae": "a"}, ValueError, "Unknown key.*pod"),
    ],
)
def test_invalid_pod_section_rejected(
    pod: dict[str, object], error: type[Exception], match: str
) -> None:
    """Verify pod.name type and blankness, and unknown pod keys."""
    with pytest.raises(error, match=match):
        from_dict({"cdc": _CDC, "pod": pod})


def test_from_dict_default_max_record_bytes() -> None:
    """Verify an omitted cap stays None so the listener derives it."""
    cfg = from_dict({"cdc": _CDC})
    assert cfg.cdc.max_record_bytes is None


def test_long_stream_name_with_default_cap_accepted() -> None:
    """Verify a long stream name does not fail config load under the default."""
    cfg = from_dict({"cdc": {**_CDC, "stream_name": "s" * 10_000}})
    assert cfg.cdc.max_record_bytes is None


def test_max_record_bytes_at_message_limit_accepted() -> None:
    """Verify a cap that exactly fills message.max.bytes is accepted, +1 is not."""
    stream = "stream"
    cap = DEFAULT_MESSAGE_MAX_BYTES - len(stream) - KAFKA_MESSAGE_OVERHEAD_BYTES
    cfg = from_dict({"cdc": {**_CDC, "stream_name": stream, "max_record_bytes": cap}})
    assert cfg.cdc.max_record_bytes == cap
    with pytest.raises(ValueError, match=r"cdc.max_record_bytes \(\d+\) exceeds"):
        from_dict({"cdc": {**_CDC, "stream_name": stream, "max_record_bytes": cap + 1}})


def test_explicit_cap_counts_stream_name_in_utf8_bytes() -> None:
    """Verify the key is sized in UTF-8 bytes, not characters."""
    stream = "\u20ac" * 10
    cap = DEFAULT_MESSAGE_MAX_BYTES - 30 - KAFKA_MESSAGE_OVERHEAD_BYTES
    assert (
        from_dict(
            {"cdc": {**_CDC, "stream_name": stream, "max_record_bytes": cap}}
        ).cdc.max_record_bytes
        == cap
    )
    with pytest.raises(ValueError, match="30-byte cdc.stream_name key"):
        from_dict({"cdc": {**_CDC, "stream_name": stream, "max_record_bytes": cap + 1}})


def test_stream_name_leaving_no_record_budget_rejected() -> None:
    """Verify a stream name that alone fills message.max.bytes is rejected."""
    longest = "s" * (DEFAULT_MESSAGE_MAX_BYTES - KAFKA_MESSAGE_OVERHEAD_BYTES)
    with pytest.raises(ValueError, match="cdc.stream_name"):
        from_dict({"cdc": {"stream_name": longest}})


def test_stream_name_too_long_for_any_version_end_rejected() -> None:
    """Verify the name, counted as key and envelope field, must leave room.

    For an L-byte name (L >= 16_384) the worst-case VersionEnd is L + 52 bytes
    and the derived budget 999_964 - L, so 499_956 bytes is the longest name.
    """
    assert from_dict({"cdc": {**_CDC, "stream_name": "s" * 499_956}})
    with pytest.raises(ValueError, match="smaller than the 500009-byte"):
        from_dict({"cdc": {**_CDC, "stream_name": "s" * 499_957}})


def test_explicit_cap_below_largest_version_end_rejected() -> None:
    """Verify an explicit cap must hold the stream's worst-case VersionEnd."""
    assert from_dict({"cdc": {**_CDC, "stream_name": "stream", "max_record_bytes": 56}})
    with pytest.raises(ValueError, match="cdc.max_record_bytes \\(55\\) is smaller"):
        from_dict({"cdc": {**_CDC, "stream_name": "stream", "max_record_bytes": 55}})
