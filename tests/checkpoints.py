"""Observer reads of checkpoint data, bypassing the lease fence."""

from importlib import import_module
from typing import Any

from fdb_kafka_bridge.cdc.checkpoint import CheckpointCursor, CheckpointStore


def peek_cursor(store: CheckpointStore, stream_name: bytes) -> CheckpointCursor | None:
    """Read a stream's stored cursor without a lease, as an operator would.

    Only for tests observing a leader they do not own; production reads are fenced.
    """
    key = store.subspace.pack((stream_name,))

    def read(tr: Any) -> bytes | None:
        return tr.get(key).value

    value = store.run_transaction(read)
    if value is None:
        return None
    fields = import_module("fdb.tuple").unpack(value)
    return CheckpointCursor(fields[1], fields[2])
