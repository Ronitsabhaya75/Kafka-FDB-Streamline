"""Live stream-registration semantics the pool relies on."""

import os
import uuid
from collections.abc import Iterator

import pytest

from fdb_kafka_bridge.cdc.client import FDBClient
from fdb_kafka_bridge.cdc.errors import CDCRangeConflictError

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("FDB_CDC_INTEGRATION") != "1",
        reason="set FDB_CDC_INTEGRATION=1 to run live FoundationDB tests",
    ),
]


@pytest.fixture
def client() -> Iterator[FDBClient]:
    client = FDBClient(api_version=800)
    client.open()
    yield client
    client.close()


@pytest.fixture
def stream(client: FDBClient) -> Iterator[bytes]:
    name = f"registration-{uuid.uuid4().hex}".encode()
    yield name
    try:
        client.remove_cdc_stream(name)
    except Exception:
        pass


def test_same_name_and_range_returns_the_existing_stream_id(
    client: FDBClient, stream: bytes
) -> None:
    first = client.register_cdc_stream(stream, b"reg/a", b"reg/b")
    second = client.register_cdc_stream(stream, b"reg/a", b"reg/b")
    assert second == first
    assert sum(1 for s in client.list_cdc_streams() if s.name == stream) == 1


def test_same_name_with_a_different_range_is_a_range_conflict(
    client: FDBClient, stream: bytes
) -> None:
    client.register_cdc_stream(stream, b"reg/a", b"reg/b")
    with pytest.raises(CDCRangeConflictError):
        client.register_cdc_stream(stream, b"reg/a", b"reg/c")
