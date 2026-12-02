"""Production CLI configuration, process exit codes and signal handling."""

import os
import signal
import threading
import time
from typing import Any
from unittest.mock import patch

import pytest

from fdb_kafka_bridge.bridge.cli import load_config, main, run_pod
from fdb_kafka_bridge.bridge.config import BridgeConfig, from_dict
from fdb_kafka_bridge.bridge.pod import PodStartRefusedError


def test_config_defaults_and_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMLINE_STREAM_NAME", "orders")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "env:9092")
    cfg = load_config(
        ["--kafka-bootstrap-servers", "flag:9092", "--subspace-prefix", "0x00ff"]
    )
    assert cfg.cdc.max_record_bytes is None
    assert cfg.kafka.topic == "fdb.cdc.orders"
    assert cfg.kafka.bootstrap_servers == "flag:9092"
    assert cfg.cdc.begin_key == b"\x00\xff"
    assert cfg.cdc.end_key == b"\x01"
    assert cfg.cdc.checkpoint_path == ("fdb-kafka-bridge", "checkpoints")
    assert cfg.pipeline.flush_timeout_seconds == 5.0
    cfg = load_config(["--topic", "custom", "--subspace-prefix", "orders:"])
    assert cfg.kafka.topic == "custom"
    assert cfg.cdc.begin_key == b"orders:"


def test_pod_name_flag_beats_env_beats_host_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("socket.gethostname", lambda: "host-1")
    assert load_config(["--stream-name", "s"]).pod.name == "host-1"
    monkeypatch.setenv("STREAMLINE_POD_NAME", "env-pod")
    assert load_config(["--stream-name", "s"]).pod.name == "env-pod"
    cfg = load_config(["--stream-name", "s", "--pod-name", "flag-pod"])
    assert cfg.pod.name == "flag-pod"


def test_transactional_id_flag_or_env_is_a_config_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as error:
        load_config(["--stream-name", "s", "--transactional-id", "tx"])
    assert error.value.code == 2
    assert "transactional_id_prefix" in capsys.readouterr().err
    monkeypatch.setenv("STREAMLINE_TRANSACTIONAL_ID", "tx")
    with pytest.raises(SystemExit) as error:
        load_config(["--stream-name", "s"])
    assert error.value.code == 2


@pytest.mark.parametrize(
    "args",
    [
        [],
        ["--stream-name", ""],
        ["--stream-name", "s", "--subspace-prefix", "0xgg"],
        ["--stream-name", "s", "--subspace-prefix", "0xffff"],
        ["--stream-name", "s", "--checkpoint-path", "a//b"],
        ["--stream-name", "s", "--flush-timeout-s", "nan"],
        ["--stream-name", "s", "--flush-timeout-s", "10"],
        ["--stream-name", "s", "--shutdown-timeout-s", "inf"],
        ["--stream-name", "s", "--topic", "a/b"],
        ["--stream-name", "s", "--max-record-bytes", "0"],
        ["--stream-name", "s", "--checkpoint-retry-limit", "-1"],
        ["--stream-name", "s", "--pod-name", " "],
    ],
)
def test_invalid_flags(args: list[str]) -> None:
    with pytest.raises(SystemExit) as error:
        load_config(args)
    assert error.value.code == 2


def test_cli_operation_timeout_configuration(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CDC_PROXY_CONSUME_POLL_TIMEOUT", "2")
    monkeypatch.setenv("STREAMLINE_ACK_TIMEOUT_S", "3")
    cfg = load_config(["--stream-name", "s"])
    assert cfg.cdc.proxy_consume_poll_timeout_seconds == 2
    assert cfg.cdc.ack_timeout_seconds == 3
    cfg = load_config(
        [
            "--stream-name",
            "s",
            "--ack-timeout-s",
            "1",
            "--proxy-consume-poll-timeout-s",
            "4",
        ]
    )
    assert cfg.cdc.ack_timeout_seconds == 1
    assert cfg.cdc.proxy_consume_poll_timeout_seconds == 4
    assert cfg.pipeline.shutdown_timeout_seconds < 30


@pytest.mark.parametrize(
    ("outcome", "code"),
    [(0, 0), (1, 1), (3, 3), (RuntimeError("bug"), 1)],
)
def test_main_returns_the_pod_exit_code(outcome: int | Exception, code: int) -> None:
    kwargs: dict[str, Any] = (
        {"side_effect": outcome}
        if isinstance(outcome, Exception)
        else {"return_value": outcome}
    )
    with patch("fdb_kafka_bridge.bridge.cli.run_pod", **kwargs):
        assert main(["--stream-name", "s"]) == code


def _config(shutdown: float = 5.0) -> BridgeConfig:
    return from_dict(
        {
            "cdc": {"stream_name": "s", "checkpoint_path": ["c"]},
            "pipeline": {"shutdown_timeout_seconds": shutdown},
        }
    )


class FakePod:
    """Stands in for ``Pod``; ``run`` plays a scripted body."""

    def __init__(self, body: Any) -> None:
        self.body = body
        self.stopped = threading.Event()

    def request_stop(self) -> None:
        self.stopped.set()

    def run(self) -> int:
        return int(self.body(self))


def _run(
    start: Any, body: Any = lambda pod: 0, *, shutdown: float = 5.0
) -> tuple[int, list[FakePod]]:
    pods: list[FakePod] = []

    def build(config: BridgeConfig, handles: object, **_: object) -> FakePod:
        pods.append(FakePod(body))
        return pods[-1]

    previous = signal.getsignal(signal.SIGTERM)
    code = run_pod(_config(shutdown), start=start, pod_factory=build)
    assert signal.getsignal(signal.SIGTERM) == previous
    return code, pods


@pytest.mark.parametrize("reason", ["fdb_open", "overlap"])
def test_refused_pod_start_exits_three(
    reason: str, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level("INFO")

    def start(config: BridgeConfig, **_: object) -> None:
        raise PodStartRefusedError(reason, "refused")

    code, pods = _run(start)
    assert code == 3 and pods == []
    assert f"pod_exit code=3 reason={reason}" in caplog.text


def test_unexpected_pod_start_failure_exits_one(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def start(config: BridgeConfig, **_: object) -> None:
        raise RuntimeError("bug")

    assert _run(start)[0] == 1
    assert 'pod_thread_died thread=pod error="RuntimeError: bug"' in caplog.text


def test_sigterm_during_pod_start_exits_zero_without_a_pod() -> None:
    def start(config: BridgeConfig, *, stop: threading.Event, **_: object) -> None:
        os.kill(os.getpid(), signal.SIGTERM)
        assert stop.wait(5)
        return None

    assert _run(start) == (0, [])


def test_hung_pod_start_still_exits_zero_within_the_shutdown_budget() -> None:
    release = threading.Event()

    def start(config: BridgeConfig, **_: object) -> None:
        os.kill(os.getpid(), signal.SIGTERM)
        release.wait(5)  # a native call that ignores stop

    began = time.monotonic()
    try:
        assert _run(start, shutdown=0.05) == (0, [])
        assert time.monotonic() - began < 1.0
    finally:
        release.set()


def test_pod_runs_after_start_and_sigterm_requests_its_stop() -> None:
    def body(pod: FakePod) -> int:
        os.kill(os.getpid(), signal.SIGTERM)
        assert pod.stopped.wait(5)
        return 0

    code, (pod,) = _run(lambda config, **_: object(), body)
    assert code == 0 and pod.stopped.is_set()


def test_sigterm_racing_the_end_of_pod_start_still_stops_the_pod() -> None:
    def start(config: BridgeConfig, *, stop: threading.Event, **_: object) -> object:
        os.kill(os.getpid(), signal.SIGTERM)
        assert stop.wait(5)
        return object()  # start finished anyway

    code, (pod,) = _run(start, lambda pod: 0 if pod.stopped.is_set() else 9)
    assert code == 0


def test_pod_exit_code_is_returned() -> None:
    assert _run(lambda config, **_: object(), lambda pod: 1)[0] == 1
