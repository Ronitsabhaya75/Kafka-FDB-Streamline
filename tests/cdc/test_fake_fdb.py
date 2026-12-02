"""The fake ``fdb`` must stay serializable when driven from several threads."""

import struct
import sys
import threading
from collections.abc import Iterator

import pytest

from tests.cdc import fake_fdb

KEY = b"counter"


@pytest.fixture
def fast_switching() -> Iterator[None]:
    previous = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    yield
    sys.setswitchinterval(previous)


def _increment(db: fake_fdb.Database) -> None:
    tr = db.create_transaction()
    while True:
        try:
            raw = tr.get(KEY).value
            tr.set(
                KEY, struct.pack("<q", struct.unpack("<q", raw)[0] + 1 if raw else 1)
            )
            tr.commit().wait()
            return
        except fake_fdb.FDBError as exc:
            tr.on_error(exc.code).wait()


@pytest.mark.usefixtures("fast_switching")
def test_concurrent_read_modify_writes_lose_no_update() -> None:
    db = fake_fdb.Database(fake_fdb.FakeClock())
    threads, per_thread = 8, 200

    def worker() -> None:
        for _ in range(per_thread):
            _increment(db)

    pool = [threading.Thread(target=worker) for _ in range(threads)]
    for thread in pool:
        thread.start()
    for thread in pool:
        thread.join()
    assert struct.unpack("<q", db[KEY])[0] == threads * per_thread
