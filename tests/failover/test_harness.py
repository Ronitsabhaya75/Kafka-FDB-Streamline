"""Takeover harness helpers that need no FDB, Kafka or pod processes."""

import logging
import sys
from pathlib import Path

import pytest

from fdb_kafka_bridge.bridge.events import log_event
from fdbkafka.cdc.v1 import mutations_pb2
from scripts.takeover_bench.harness import (
    PodProcess,
    check_delivery,
    group_versions,
    parse_event,
)


def test_parses_an_event_line_written_by_the_cli_format() -> None:
    line = (
        "2026-12-01 11:25:00,123 ERROR fdb_kafka_bridge.events "
        'stream_blocked stream=orders reason=missing_stream epoch=7 error="x = y"'
    )
    assert parse_event(line) == (
        "stream_blocked",
        {
            "stream": "orders",
            "reason": "missing_stream",
            "epoch": "7",
            "error": "x = y",
        },
    )


def test_ignores_lines_from_other_loggers_and_tracebacks() -> None:
    assert (
        parse_event("2026-12-01 11:25:00,123 INFO fdb_kafka_bridge.pod claim_start")
        is None
    )
    assert parse_event('  File "x.py", line 1, in <module>') is None
    assert parse_event("") is None


def test_round_trips_log_event_output() -> None:
    handler = _Capture()
    logger = logging.getLogger("fdb_kafka_bridge.events")
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    try:
        log_event("first_consume", stream=b"s 1", epoch=3, resume_version=None)
    finally:
        logger.removeHandler(handler)
    assert parse_event(handler.lines[0]) == (
        "first_consume",
        {"stream": "0x732031", "epoch": "3", "resume_version": "none"},
    )


class _Capture(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.lines: list[str] = []
        self.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
        )

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(self.format(record))


EXPECTED = {10: b"k0", 20: b"k1", 30: b"k2", 40: b"k3"}


def _delivered(*versions: int) -> list[tuple[int, frozenset[bytes]]]:
    return [(v, frozenset({EXPECTED[v]})) for v in versions]


def test_in_order_delivery_with_no_takeover_passes() -> None:
    assert check_delivery(EXPECTED, _delivered(10, 20, 30, 40), []) == []


@pytest.mark.parametrize(
    ("delivered", "problem"),
    [
        (_delivered(10, 20, 40), "missing version 30"),
        (
            [*_delivered(10, 20), (30, frozenset({b"other"})), *_delivered(40)],
            "missing version 30",
        ),
    ],
)
def test_a_lost_version_group_fails(
    delivered: list[tuple[int, frozenset[bytes]]], problem: str
) -> None:
    assert problem in " ".join(check_delivery(EXPECTED, delivered, []))


def test_one_rewind_above_the_resume_version_per_takeover_passes() -> None:
    delivered = _delivered(10, 20, 30, 20, 30, 40)
    assert check_delivery(EXPECTED, delivered, [10]) == []


def test_a_rewind_with_no_takeover_fails() -> None:
    problems = check_delivery(EXPECTED, _delivered(10, 20, 30, 20, 30, 40), [])
    assert any("rewind" in p for p in problems)


def test_a_rewind_to_or_below_the_checkpoint_fails() -> None:
    problems = check_delivery(EXPECTED, _delivered(10, 20, 30, 20, 30, 40), [20])
    assert any("rewind" in p for p in problems)


def test_two_rewinds_need_two_takeovers() -> None:
    delivered = _delivered(10, 20, 30, 30, 40, 40)
    assert check_delivery(EXPECTED, delivered, [20]) != []
    assert check_delivery(EXPECTED, delivered, [20, 30]) == []


def test_a_takeover_with_no_checkpoint_allows_any_rewind() -> None:
    assert check_delivery(EXPECTED, _delivered(10, 20, 10, 20, 30, 40), [None]) == []


def _batch(version: int, *keys: bytes) -> bytes:
    record = mutations_pb2.FDBMutationRecord(stream_name="s")
    for index, key in enumerate(keys):
        mutation = record.batch.mutations.add()
        mutation.version_index.fdb_version = version
        mutation.version_index.sequence_no = index
        mutation.single_key_mutation.key = key
    return record.SerializeToString()


def _end(version: int) -> bytes:
    record = mutations_pb2.FDBMutationRecord(stream_name="s")
    record.version_end.fdb_version = version
    return record.SerializeToString()


def test_groups_split_batches_by_version_end() -> None:
    values = [
        _batch(10, b"a"),
        _batch(10, b"b"),
        _end(10),
        _end(15),
        _batch(20, b"c"),
        _end(20),
        _batch(20, b"c"),
        _end(20),
    ]
    assert group_versions(values) == [
        (10, frozenset({b"a", b"b"})),
        (15, frozenset()),
        (20, frozenset({b"c"})),
        (20, frozenset({b"c"})),
    ]


def test_pod_process_collects_events_tees_output_and_reports_exit(
    tmp_path: Path,
) -> None:
    script = (
        "print('starting');"
        "print('2026-01-01 00:00:00,000 INFO fdb_kafka_bridge.events "
        "first_consume stream=s epoch=2');"
        "import sys; sys.exit(3)"
    )
    pod = PodProcess("pod-a", [sys.executable, "-c", script], log_dir=tmp_path)
    event = pod.wait_event("first_consume", timeout=10)
    assert (event.pod, event.name, event.fields) == (
        "pod-a",
        "first_consume",
        {"stream": "s", "epoch": "2"},
    )
    assert pod.exit_code(timeout=10) == 3
    assert pod.events_since(event.t_recv - 1) == [event]
    assert "starting" in (tmp_path / "pod-a.log").read_text()
