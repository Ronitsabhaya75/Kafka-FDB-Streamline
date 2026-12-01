"""Supervisor CLI configuration, exit codes and signal-driven teardown."""

from __future__ import annotations

import json
import os
import signal
import threading
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from fdb_kafka_bridge.bridge.stream_spec import StreamSpec
from fdb_kafka_bridge.bridge.supervisor import StreamSupervisor, WorkerBridge
from fdb_kafka_bridge.bridge.supervisor_cli import load_config, main, run_supervisor


def _two_stream_config() -> dict[str, object]:
    return {
        "fdb": {"api_version": 800, "cluster_file": None},
        "kafka_bootstrap_servers": "localhost:9092",
        "pipeline": {"flush_timeout_seconds": 10.0},
        "shutdown_timeout_seconds": 5.0,
        "streams": [
            {
                "source_id": "a",
                "stream_name": "s1",
                "begin_key": "61",
                "end_key": "62",
                "topic": "t1",
                "cursor_file": "/tmp/c1.json",
            },
            {
                "source_id": "b",
                "stream_name": "s2",
                "begin_key": "62",
                "end_key": "63",
                "topic": "t2",
                "cursor_file": "/tmp/c2.json",
            },
        ],
    }


def _fake_factory() -> (
    tuple[Callable[[StreamSpec], WorkerBridge], dict[str, MagicMock]]
):
    """Build a factory that returns MagicMock bridges keyed by stream name."""

    bridges: dict[str, MagicMock] = {}

    def factory(spec: StreamSpec) -> WorkerBridge:
        bridge = MagicMock(name=f"bridge-{spec.stream_name}")
        shutdown = threading.Event()

        bridge.start = MagicMock()
        bridge.run = MagicMock(side_effect=lambda: shutdown.wait(30))
        bridge.request_shutdown = MagicMock(side_effect=shutdown.set)
        bridge.stop = MagicMock()
        bridges[spec.stream_name] = bridge
        return bridge

    return factory, bridges


def test_load_config_reads_json(tmp_path: Path) -> None:
    path = tmp_path / "supervisor.json"
    path.write_text(json.dumps(_two_stream_config()), encoding="utf-8")
    cfg = load_config(["--config", str(path)])
    assert len(cfg.streams) == 2
    assert cfg.shutdown_timeout_seconds == 5.0


def test_load_config_invalid_raises_exit_code_two(tmp_path: Path) -> None:
    path = tmp_path / "bad.json"
    path.write_text("{", encoding="utf-8")
    with pytest.raises(SystemExit) as error:
        load_config(["--config", str(path)])
    assert error.value.code == 2


def test_run_supervisor_starts_and_stops_two_streams() -> None:
    factory, bridges = _fake_factory()
    supervisor = StreamSupervisor(
        MagicMock(resolve=MagicMock(return_value=())),
        bridge_factory=factory,
        shutdown_timeout_seconds=5.0,
    )

    def resolve() -> Sequence[StreamSpec]:
        return (
            StreamSpec(
                source_id="a",
                stream_name="s1",
                begin_key=b"a",
                end_key=b"b",
                topic="t1",
                cursor_file="/tmp/c1.json",
            ),
            StreamSpec(
                source_id="b",
                stream_name="s2",
                begin_key=b"b",
                end_key=b"c",
                topic="t2",
                cursor_file="/tmp/c2.json",
            ),
        )

    supervisor._resolver.resolve = resolve  # type: ignore[method-assign]

    stop = threading.Event()

    def trigger_stop() -> None:
        stop.wait(0.5)
        os.kill(os.getpid(), signal.SIGTERM)

    threading.Thread(target=trigger_stop, daemon=True).start()
    previous = signal.getsignal(signal.SIGTERM)
    try:
        run_supervisor(supervisor, shutdown_timeout_seconds=5.0)
    finally:
        stop.set()
    assert signal.getsignal(signal.SIGTERM) == previous

    assert bridges["s1"].start.called
    assert bridges["s2"].start.called
    assert bridges["s1"].stop.called
    assert bridges["s2"].stop.called
    assert bridges["s1"].request_shutdown.called
    assert bridges["s2"].request_shutdown.called


def test_sigterm_requests_supervisor_shutdown() -> None:
    factory, _bridges = _fake_factory()
    supervisor = StreamSupervisor(
        MagicMock(resolve=MagicMock(return_value=())),
        bridge_factory=factory,
        shutdown_timeout_seconds=5.0,
    )
    request_shutdown = MagicMock(wraps=supervisor.request_shutdown)
    supervisor.request_shutdown = request_shutdown  # type: ignore[method-assign]

    from fdb_kafka_bridge.bridge.stream_spec import StreamSpec

    spec = StreamSpec(
        source_id="a",
        stream_name="s1",
        begin_key=b"a",
        end_key=b"b",
        topic="t1",
        cursor_file="/tmp/c1.json",
    )
    supervisor._resolver.resolve = MagicMock(return_value=(spec,))  # type: ignore[method-assign]

    def send_sigterm() -> None:
        time.sleep(0.5)
        os.kill(os.getpid(), signal.SIGTERM)

    threading.Thread(target=send_sigterm, daemon=True).start()
    previous = signal.getsignal(signal.SIGTERM)
    run_supervisor(supervisor, shutdown_timeout_seconds=5.0)
    assert signal.getsignal(signal.SIGTERM) == previous
    request_shutdown.assert_called()


@pytest.mark.parametrize(
    "error",
    [RuntimeError("start failed"), TimeoutError("stop slow")],
)
def test_main_runtime_failure_returns_one(tmp_path: Path, error: BaseException) -> None:
    path = tmp_path / "cfg.json"
    path.write_text(json.dumps(_two_stream_config()), encoding="utf-8")
    with patch(
        "fdb_kafka_bridge.bridge.supervisor_cli.run_supervisor",
        side_effect=error,
    ):
        assert main(["--config", str(path)]) == 1


def test_main_clean_stop_returns_zero(tmp_path: Path) -> None:
    path = tmp_path / "cfg.json"
    path.write_text(json.dumps(_two_stream_config()), encoding="utf-8")
    with patch("fdb_kafka_bridge.bridge.supervisor_cli.run_supervisor"):
        assert main(["--config", str(path)]) == 0


def test_main_invalid_config_raises_exit_code_two(tmp_path: Path) -> None:
    path = tmp_path / "cfg.json"
    path.write_text(json.dumps({"unknown_root_key": True}), encoding="utf-8")
    with pytest.raises(SystemExit) as error:
        main(["--config", str(path)])
    assert error.value.code == 2
