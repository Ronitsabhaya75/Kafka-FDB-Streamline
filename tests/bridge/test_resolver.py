"""Tests for StaticConfigResolver."""

from __future__ import annotations

import pytest

from fdb_kafka_bridge.bridge.resolver import StaticConfigResolver
from fdb_kafka_bridge.bridge.stream_spec import StreamSpec


def _spec(name: str, begin: bytes, end: bytes, cursor: str) -> StreamSpec:
    return StreamSpec(
        source_id="src",
        stream_name=name,
        begin_key=begin,
        end_key=end,
        topic=f"t-{name}",
        cursor_file=cursor,
    )


def test_resolve_returns_validated_tuple() -> None:
    specs = (
        _spec("a", b"a", b"m", "/tmp/a.json"),
        _spec("b", b"m", b"z", "/tmp/b.json"),
    )
    assert StaticConfigResolver(specs).resolve() == specs


def test_resolve_rejects_overlap() -> None:
    specs = (
        _spec("a", b"a", b"m", "/tmp/a.json"),
        _spec("b", b"k", b"z", "/tmp/b.json"),
    )
    with pytest.raises(ValueError, match="overlap"):
        StaticConfigResolver(specs).resolve()
