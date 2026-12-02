import pytest

from fdb_kafka_bridge.cdc.checkpoint import CheckpointCursor
from tests.cdc.fake_fdb import make_env
from tests.checkpoints import peek_cursor


def test_peek_reads_another_owners_cursor_without_a_lease(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env = make_env(monkeypatch)
    assert peek_cursor(env.store, b"s") is None
    claimed = env.leases().claim(b"s")
    assert claimed is not None
    env.store.save(b"s", CheckpointCursor(1, 10), claimed.lease)
    assert peek_cursor(env.store, b"s") == CheckpointCursor(1, 10)
