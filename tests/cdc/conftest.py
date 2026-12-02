"""Lease environments: the in-memory fake and, when enabled, live FoundationDB."""

import os
import signal
import uuid
from collections.abc import Iterator
from importlib import import_module

import pytest

from fdb_kafka_bridge.cdc.checkpoint import CheckpointStore, SinkIdentity
from fdb_kafka_bridge.cdc.client import FDBClient
from tests.cdc import fake_fdb
from tests.cdc.fake_fdb import LeaseEnv, make_env

LIVE = os.environ.get("FDB_CDC_INTEGRATION") == "1"
LIVE_TEST_TIMEOUT_S = 30.0


def _live_timed_out(signum: int, frame: object) -> None:
    raise TimeoutError(f"live lease test exceeded {LIVE_TEST_TIMEOUT_S} s")


@pytest.fixture
def fake_env(monkeypatch: pytest.MonkeyPatch) -> LeaseEnv:
    return make_env(monkeypatch)


@pytest.fixture(
    params=[
        "fake",
        pytest.param(
            "live",
            marks=[
                pytest.mark.integration,
                pytest.mark.skipif(not LIVE, reason="requires live FDB"),
            ],
        ),
    ]
)
def lease_env(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> Iterator[LeaseEnv]:
    if request.param == "fake":
        yield make_env(monkeypatch)
        return
    client = FDBClient()
    client.open()
    store = CheckpointStore(
        client,
        sink=SinkIdentity("cluster", "topic"),
        path=("bridge-tests", uuid.uuid4().hex),
    )
    store.open()
    # FakeClock never advances on its own, so a real-FDB retry loop bounded only by
    # the fake clock would spin forever; fail the test on wall-clock time instead.
    previous = signal.signal(signal.SIGALRM, _live_timed_out)
    signal.setitimer(signal.ITIMER_REAL, LIVE_TEST_TIMEOUT_S)
    try:
        yield LeaseEnv(
            "live", import_module("fdb"), fake_fdb.FakeClock(), store, monkeypatch
        )
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)
        begin, end = store.key_range()
        del client.db[begin:end]
        client.close()
