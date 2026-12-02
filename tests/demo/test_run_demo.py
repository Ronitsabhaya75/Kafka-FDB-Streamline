"""Unit tests for the demo's pod teardown (no FDB or Kafka needed)."""

import importlib
import sys
import threading
from types import ModuleType
from unittest.mock import create_autospec

import pytest

from fdb_kafka_bridge.bridge.pod import Pod


@pytest.fixture
def run_demo(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    # run_demo imports fdb at module level; only the FDB-writing helpers use it.
    monkeypatch.setitem(sys.modules, "fdb", ModuleType("fdb"))
    monkeypatch.delitem(sys.modules, "demo.run_demo", raising=False)
    return importlib.import_module("demo.run_demo")


def _thread(alive: bool) -> threading.Thread:
    thread = create_autospec(threading.Thread, instance=True)
    thread.is_alive.return_value = alive
    return thread


def test_stop_requests_shutdown_and_joins_the_pod_thread(
    run_demo: ModuleType,
) -> None:
    pod = create_autospec(Pod, instance=True)
    thread = _thread(alive=False)

    run_demo._stop_pod(pod, thread, budget=3.0)

    pod.request_stop.assert_called_once_with()
    thread.join.assert_called_once_with(3.0)


def test_pod_thread_still_running_after_the_budget_is_reported(
    run_demo: ModuleType, capsys: pytest.CaptureFixture[str]
) -> None:
    pod = create_autospec(Pod, instance=True)

    run_demo._stop_pod(pod, _thread(alive=True), budget=1.0)

    assert "pod thread still running" in capsys.readouterr().err


def test_pod_without_a_thread_is_only_asked_to_stop(run_demo: ModuleType) -> None:
    pod = create_autospec(Pod, instance=True)

    run_demo._stop_pod(pod, None, budget=1.0)

    pod.request_stop.assert_called_once_with()


def test_no_pod_is_a_no_op(run_demo: ModuleType) -> None:
    run_demo._stop_pod(None, None, budget=1.0)
