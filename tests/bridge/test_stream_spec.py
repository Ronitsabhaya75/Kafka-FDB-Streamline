"""Unit tests for StreamSpec validation and overlap rejection."""

from __future__ import annotations

import pytest

from fdb_kafka_bridge.bridge.stream_spec import (
    StreamSpec,
    stream_key,
    validate_stream_spec,
    validate_stream_specs,
)


def _spec(**overrides: object) -> StreamSpec:
    base = dict(
        source_id="src",
        stream_name="s1",
        begin_key=b"a",
        end_key=b"b",
        topic="t1",
        cursor_file="/tmp/c1.json",
        checkpoint_path=None,
        transactional_id=None,
        max_record_bytes=None,
    )
    base.update(overrides)
    return StreamSpec(**base)  # type: ignore[arg-type]


def test_stream_key() -> None:
    assert stream_key(_spec()) == ("src", "s1")


def test_validate_rejects_empty_source_id() -> None:
    with pytest.raises(ValueError, match="source_id"):
        validate_stream_spec(_spec(source_id=" "))


def test_validate_rejects_missing_checkpoint_and_cursor() -> None:
    with pytest.raises(ValueError, match="cursor_file|checkpoint_path"):
        validate_stream_spec(_spec(cursor_file=None, checkpoint_path=None))


def test_validate_rejects_both_checkpoint_and_cursor() -> None:
    with pytest.raises(ValueError, match="cursor_file|checkpoint_path"):
        validate_stream_spec(
            _spec(cursor_file="/tmp/c.json", checkpoint_path=("ckpt", "s1"))
        )


def test_validate_specs_rejects_duplicate_keys() -> None:
    with pytest.raises(ValueError, match="duplicate"):
        validate_stream_specs([_spec(), _spec(topic="other")])


def test_validate_specs_rejects_duplicate_stream_name() -> None:
    with pytest.raises(ValueError, match="stream_name"):
        validate_stream_specs(
            [_spec(), _spec(source_id="other", topic="t2", cursor_file="/tmp/c2.json")]
        )


def test_validate_specs_rejects_overlapping_ranges() -> None:
    a = _spec(stream_name="a", begin_key=b"a", end_key=b"m", cursor_file="/tmp/a.json")
    b = _spec(
        source_id="src",
        stream_name="b",
        begin_key=b"k",
        end_key=b"z",
        topic="t2",
        cursor_file="/tmp/b.json",
    )
    with pytest.raises(ValueError, match="overlap"):
        validate_stream_specs([a, b])


def test_validate_specs_rejects_overlap_across_source_ids() -> None:
    a = _spec(stream_name="a", begin_key=b"a", end_key=b"m", cursor_file="/tmp/a.json")
    b = _spec(
        source_id="other",
        stream_name="b",
        begin_key=b"k",
        end_key=b"z",
        topic="t2",
        cursor_file="/tmp/b.json",
    )
    with pytest.raises(ValueError, match="overlapping"):
        validate_stream_specs([a, b])


def test_validate_specs_rejects_duplicate_cursor_file() -> None:
    a = _spec(stream_name="a", cursor_file="/tmp/shared.json")
    b = _spec(
        source_id="other",
        stream_name="b",
        begin_key=b"m",
        end_key=b"z",
        topic="t2",
        cursor_file="/tmp/shared.json",
    )
    with pytest.raises(ValueError, match="cursor_file"):
        validate_stream_specs([a, b])


def test_validate_specs_rejects_cursor_file_equal_after_normalization() -> None:
    a = _spec(stream_name="a", cursor_file="/tmp/shared.json")
    b = _spec(
        stream_name="b",
        begin_key=b"m",
        end_key=b"z",
        topic="t2",
        cursor_file="/tmp/sub/../shared.json",
    )
    with pytest.raises(ValueError, match="cursor_file"):
        validate_stream_specs([a, b])


def test_validate_specs_allows_checkpoint_path_specs_without_cursor_file() -> None:
    a = _spec(stream_name="a", cursor_file=None, checkpoint_path=("ckpt", "a"))
    b = _spec(
        stream_name="b",
        begin_key=b"m",
        end_key=b"z",
        topic="t2",
        cursor_file=None,
        checkpoint_path=("ckpt", "b"),
    )
    validate_stream_specs([a, b])


def test_validate_specs_rejects_duplicate_transactional_id() -> None:
    a = _spec(transactional_id="tx", cursor_file="/tmp/a.json")
    b = _spec(
        stream_name="s2",
        begin_key=b"m",
        end_key=b"z",
        topic="t2",
        cursor_file="/tmp/b.json",
        transactional_id="tx",
    )
    with pytest.raises(ValueError, match="transactional_id"):
        validate_stream_specs([a, b])


def test_validate_specs_accepts_disjoint() -> None:
    a = _spec(cursor_file="/tmp/a.json")
    b = _spec(
        stream_name="s2",
        begin_key=b"m",
        end_key=b"z",
        topic="t2",
        cursor_file="/tmp/b.json",
        transactional_id="tx-2",
    )
    validate_stream_specs([a, b])
