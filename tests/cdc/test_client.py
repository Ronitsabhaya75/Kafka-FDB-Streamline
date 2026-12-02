"""Unit tests for FDBClient and init_fdb."""

from collections import namedtuple
from unittest.mock import MagicMock, patch

import pytest

from fdb_kafka_bridge.cdc.client import FDBClient, init_fdb
from fdb_kafka_bridge.cdc.errors import (
    CDCInvalidCursorError,
    CDCInvalidRangeError,
    CDCNotSupportedError,
    CDCRangeConflictError,
    CDCTerminalError,
)

MockCursor = namedtuple("MockCursor", ["stream_id", "last_consumed_version"])


def test_init_fdb_version_too_low() -> None:
    with pytest.raises(CDCNotSupportedError, match="API version 800 or later"):
        init_fdb(api_version=730)


def test_init_fdb_version_too_low_without_fdb() -> None:
    with patch("fdb_kafka_bridge.cdc.client.fdb", None):
        with pytest.raises(CDCNotSupportedError, match="API version 800 or later"):
            init_fdb(api_version=730)


def test_init_fdb_missing_module() -> None:
    with patch("fdb_kafka_bridge.cdc.client.fdb", None):
        with pytest.raises(CDCNotSupportedError, match="bindings.*not installed"):
            init_fdb(800)


def test_init_fdb_idempotent() -> None:
    mock_fdb = MagicMock()
    mock_fdb.get_api_version.return_value = 800
    with patch("fdb_kafka_bridge.cdc.client.fdb", mock_fdb):
        init_fdb(800)
        mock_fdb.api_version.assert_not_called()


def test_init_fdb_conflicting_version() -> None:
    mock_fdb = MagicMock()
    mock_fdb.get_api_version.return_value = 740
    with patch("fdb_kafka_bridge.cdc.client.fdb", mock_fdb):
        with pytest.raises(RuntimeError, match="already initialized to 740"):
            init_fdb(800)


def test_fdb_client_open_and_close() -> None:
    mock_fdb = MagicMock()
    mock_fdb.get_api_version.return_value = 800
    mock_db = MagicMock()
    mock_fdb.open.return_value = mock_db

    with patch("fdb_kafka_bridge.cdc.client.fdb", mock_fdb):
        client = FDBClient(cluster_file="/etc/fdb.cluster", api_version=800)
        db = client.open()
        assert db is mock_db
        mock_fdb.open.assert_called_once_with("/etc/fdb.cluster")

        # Second access via property uses cached db
        assert client.db is mock_db
        assert mock_fdb.open.call_count == 1

        client.close()
        assert client._db is None


def test_fdb_client_context_manager() -> None:
    mock_fdb = MagicMock()
    mock_fdb.get_api_version.return_value = 800
    mock_db = MagicMock()
    mock_fdb.open.return_value = mock_db

    with patch("fdb_kafka_bridge.cdc.client.fdb", mock_fdb):
        with FDBClient(cluster_file=None) as client:
            assert client.db is mock_db
        assert client._db is None


def test_fdb_client_cdc_delegates() -> None:
    mock_fdb = MagicMock()
    mock_fdb.get_api_version.return_value = 800
    mock_db = MagicMock()
    mock_fdb.open.return_value = mock_db

    mock_db.register_cdc_stream.return_value.wait.return_value = 42
    mock_db.create_cdc_consumer.return_value.wait.return_value = MagicMock()
    mock_db.resume_cdc_consumer.return_value.wait.return_value = MagicMock()
    mock_db.remove_cdc_stream.return_value.wait.return_value = None
    mock_db.list_cdc_streams.return_value.wait.return_value = ["stream1", "stream2"]

    with patch("fdb_kafka_bridge.cdc.client.fdb", mock_fdb):
        client = FDBClient()

        # register_cdc_stream with str name
        stream_id = client.register_cdc_stream("test_stream", b"\x00", b"\xff")
        assert stream_id == 42
        mock_db.register_cdc_stream.assert_called_once_with(
            b"test_stream", b"\x00", b"\xff"
        )

        # create_cdc_consumer
        consumer = client.create_cdc_consumer("test_stream")
        assert consumer is not None
        mock_db.create_cdc_consumer.assert_called_once_with(b"test_stream")

        # resume_cdc_consumer
        cursor = MockCursor(42, 100)
        resumed = client.resume_cdc_consumer(cursor)
        assert resumed is not None
        mock_db.resume_cdc_consumer.assert_called_once_with(cursor)

        # remove_cdc_stream
        client.remove_cdc_stream("test_stream")
        mock_db.remove_cdc_stream.assert_called_once_with(b"test_stream")

        # list_cdc_streams
        streams = client.list_cdc_streams()
        assert streams == ["stream1", "stream2"]

        mock_db.get_read_version.return_value = 123
        assert client.get_read_version() == 123


class _NativeError(Exception):
    def __init__(self, code: int) -> None:
        super().__init__(f"fdb error {code}")
        self.code = code


def _registering_client(error: Exception) -> FDBClient:
    client = FDBClient()
    db = MagicMock()
    db.register_cdc_stream.return_value.wait.side_effect = error
    client._db = db
    return client


def test_register_with_a_different_range_is_a_range_conflict() -> None:
    native = _NativeError(2000)
    client = _registering_client(native)
    with pytest.raises(CDCRangeConflictError) as raised:
        client.register_cdc_stream("orders", b"a", b"b")
    assert raised.value.__cause__ is native
    assert not isinstance(raised.value, CDCTerminalError)


def test_register_propagates_other_native_errors_unchanged() -> None:
    native = _NativeError(1020)
    client = _registering_client(native)
    with pytest.raises(_NativeError) as raised:
        client.register_cdc_stream("orders", b"a", b"b")
    assert raised.value is native


@pytest.mark.parametrize(
    ("begin_key", "end_key"),
    [(b"z", b"a"), (b"a", b"a"), ("a", b"z")],
)
def test_register_cdc_stream_rejects_invalid_range(
    begin_key: object, end_key: object
) -> None:
    client = FDBClient()
    with pytest.raises(CDCInvalidRangeError):
        client.register_cdc_stream("stream", begin_key, end_key)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "cursor",
    [
        (42, 100),
        MockCursor(-1, 100),
        MockCursor(2**64, 100),
        MockCursor(42, 2**63),
        MockCursor(True, 100),
    ],
)
def test_resume_cdc_consumer_rejects_invalid_cursor(cursor: object) -> None:
    client = FDBClient()
    with pytest.raises(CDCInvalidCursorError):
        client.resume_cdc_consumer(cursor)


def test_native_cdc_unavailable_is_mapped_to_package_error() -> None:
    client = FDBClient()
    client._db = MagicMock()
    client._db.create_cdc_consumer.side_effect = RuntimeError(
        "native CDC does not support this client"
    )

    with pytest.raises(CDCNotSupportedError, match="native CDC"):
        client.create_cdc_consumer("stream")


def test_unrelated_runtime_error_is_not_reclassified() -> None:
    client = FDBClient()
    client._db = MagicMock()
    client._db.create_cdc_consumer.side_effect = RuntimeError("network failed")

    with pytest.raises(RuntimeError, match="network failed"):
        client.create_cdc_consumer("stream")


@pytest.mark.parametrize("version", [99, 100, 101])
def test_resume_retention_boundary(version: int) -> None:
    from types import SimpleNamespace

    from fdb_kafka_bridge.cdc.errors import CDCInvalidCursorError

    client = FDBClient()
    client.list_cdc_streams = MagicMock(
        return_value=[SimpleNamespace(name=b"s", stream_id=1, min_version=101)]
    )
    cursor = SimpleNamespace(stream_id=1, last_consumed_version=version)
    if version == 99:
        with pytest.raises(CDCInvalidCursorError, match="retained history"):
            client.validate_resume_cursor(b"s", cursor)
    else:
        client.validate_resume_cursor(b"s", cursor)


def test_resume_missing_or_replaced_registration() -> None:
    from types import SimpleNamespace

    from fdb_kafka_bridge.cdc.errors import CDCInvalidCursorError

    client = FDBClient()
    cursor = SimpleNamespace(stream_id=1, last_consumed_version=100)
    for streams in ([], [SimpleNamespace(name=b"s", stream_id=2)]):
        client.list_cdc_streams = MagicMock(return_value=streams)
        with pytest.raises(CDCInvalidCursorError, match="registration"):
            client.validate_resume_cursor(b"s", cursor)
