"""Pod-start overlap guard and per-tenure stream checks."""

import logging
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

from fdb_kafka_bridge.bridge.startup import (
    StartupError,
    StreamSpec,
    check_stream,
    prepare_pod,
    register_streams,
)
from fdb_kafka_bridge.cdc.checkpoint import (
    CheckpointCursor,
    CheckpointFencedError,
    CheckpointOverlapError,
    checkpoint_key_range,
)
from fdb_kafka_bridge.cdc.errors import CDCInvalidCursorError
from fdb_kafka_bridge.cdc.lease import Lease
from tests.cdc.fake_fdb import LeaseEnv, make_env

S = b"s"
PATH = ("fdb-kafka-bridge", "checkpoints")


class _MultiRange:
    name = S
    stream_id = 1

    @property
    def begin_key(self) -> bytes:
        raise ValueError("Use ranges")


def _stream(name: bytes = S, begin: bytes = b"a", end: bytes = b"b") -> Any:
    return SimpleNamespace(name=name, stream_id=1, begin_key=begin, end_key=end)


def _client(*streams: Any) -> MagicMock:
    client = MagicMock()
    client.list_cdc_streams.return_value = list(streams)
    return client


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch) -> LeaseEnv:
    return make_env(monkeypatch)


@pytest.fixture
def lease(env: LeaseEnv) -> Lease:
    claimed = env.leases().claim(S)
    assert claimed is not None
    return claimed.lease


# --- prepare_pod


@pytest.mark.usefixtures("env")
def test_guard_captures_registered_ranges_and_configured_ranges_of_missing() -> None:
    client = _client(_stream(b"x", b"a", b"b"), _MultiRange())
    specs = [
        StreamSpec(b"x", "t", (b"z", b"zz")),  # registered range wins
        StreamSpec(b"y", "t", (b"c", b"d")),  # missing: configured range
        StreamSpec(b"w", "t", None),  # missing, no range: nothing captured
        StreamSpec(S, "t", None),  # multi-range: skipped, blocks after claim
    ]
    assert prepare_pod(client, PATH, specs) == [(b"a", b"b"), (b"c", b"d")]
    client.list_cdc_streams.assert_called_once_with()
    client.register_cdc_stream.assert_not_called()


@pytest.mark.usefixtures("env")
@pytest.mark.parametrize("registered", [True, False])
def test_guard_refuses_a_store_inside_a_captured_range(registered: bool) -> None:
    begin, end = checkpoint_key_range(PATH)
    client = _client(_stream(S, begin, end)) if registered else _client()
    with pytest.raises(CheckpointOverlapError):
        prepare_pod(client, PATH, [StreamSpec(S, "t", (begin, end))])
    client.register_cdc_stream.assert_not_called()


# --- register_streams


def test_registers_only_missing_streams_with_a_range() -> None:
    client = _client(_stream(b"x"))
    register_streams(
        client,
        [
            StreamSpec(b"x", "t", (b"a", b"b")),
            StreamSpec(b"y", "t", (b"c", b"d")),
            StreamSpec(b"w", "t", None),
        ],
    )
    client.register_cdc_stream.assert_called_once_with(b"y", b"c", b"d")


# --- check_stream


@pytest.mark.parametrize(
    ("streams", "configured", "reason"),
    [
        ([], None, "missing_stream"),
        ([], (b"a", b"b"), "missing_stream"),
        ([_stream()], (b"c", b"d"), "range_mismatch"),
        ([_MultiRange()], None, "multi_range"),
        ([_MultiRange()], (b"a", b"b"), "multi_range"),
    ],
)
def test_failed_checks_name_their_reason(
    env: LeaseEnv,
    lease: Lease,
    streams: list[Any],
    configured: tuple[bytes, bytes] | None,
    reason: str,
) -> None:
    client = _client(*streams)
    with pytest.raises(StartupError) as raised:
        check_stream(client, env.store, lease, configured)
    assert raised.value.reason == reason
    client.register_cdc_stream.assert_not_called()


def test_checkpoint_of_another_registration_is_refused(
    env: LeaseEnv, lease: Lease
) -> None:
    env.store.save(S, CheckpointCursor(2, 10), lease)
    with pytest.raises(StartupError) as raised:
        check_stream(_client(_stream()), env.store, lease, None)
    assert raised.value.reason == "stream_id_mismatch"


@pytest.mark.parametrize("configured", [None, (b"a", b"b")])
def test_resume_cursor_is_loaded_under_the_lease_and_validated(
    env: LeaseEnv, lease: Lease, configured: tuple[bytes, bytes] | None
) -> None:
    env.store.save(S, CheckpointCursor(1, 10), lease)
    client = _client(_stream())
    assert check_stream(client, env.store, lease, configured) == CheckpointCursor(1, 10)
    client.validate_resume_cursor.assert_called_once_with(S, CheckpointCursor(1, 10))


def test_invalid_resume_cursor_propagates(env: LeaseEnv, lease: Lease) -> None:
    env.store.save(S, CheckpointCursor(1, 10), lease)
    client = _client(_stream())
    client.validate_resume_cursor.side_effect = CDCInvalidCursorError("stale")
    with pytest.raises(CDCInvalidCursorError):
        check_stream(client, env.store, lease, None)


def test_no_checkpoint_warns_and_resumes_from_min_version(
    env: LeaseEnv, lease: Lease, caplog: pytest.LogCaptureFixture
) -> None:
    with caplog.at_level(logging.WARNING):
        assert check_stream(_client(_stream()), env.store, lease, None) is None
    assert "min_version" in caplog.text


def test_checks_are_fenced_by_the_lease(env: LeaseEnv, lease: Lease) -> None:
    assert env.leases().release(lease)
    with pytest.raises(CheckpointFencedError):
        check_stream(_client(_stream()), env.store, lease, None)
