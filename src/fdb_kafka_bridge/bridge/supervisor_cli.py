"""Multi-stream supervisor CLI: concurrent Bridge workers from JSON configuration."""

from __future__ import annotations

import argparse
import json
import logging
import signal
import threading
import time
from pathlib import Path
from types import FrameType
from typing import Any

from fdb_kafka_bridge.bridge.pipeline import Bridge
from fdb_kafka_bridge.bridge.resolver import StaticConfigResolver
from fdb_kafka_bridge.bridge.supervisor import StreamSupervisor
from fdb_kafka_bridge.bridge.supervisor_config import (
    SupervisorConfig,
    bridge_config_for_spec,
    supervisor_from_dict,
)

logger = logging.getLogger(__name__)


def load_config(argv: list[str] | None = None) -> SupervisorConfig:
    """Parse ``--config`` into a validated :class:`SupervisorConfig`.

    Args:
        argv: Arguments without program name; ``None`` reads ``sys.argv``.

    Returns:
        Parsed supervisor configuration.

    Raises:
        SystemExit: Code two for invalid arguments or configuration.
    """
    parser = argparse.ArgumentParser(
        description="Run multiple FoundationDB CDC → Kafka bridge streams"
    )
    parser.add_argument(
        "--config",
        required=True,
        type=Path,
        metavar="PATH",
        help="JSON supervisor configuration file",
    )
    args = parser.parse_args(argv)
    try:
        raw = json.loads(args.config.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise TypeError("configuration root must be a JSON object")
        return supervisor_from_dict(raw)
    except (OSError, json.JSONDecodeError, TypeError, ValueError) as exc:
        parser.error(str(exc))


def run_supervisor(
    supervisor: StreamSupervisor, *, shutdown_timeout_seconds: float
) -> None:
    """Run the supervisor with signal handling and bounded teardown on the main thread.

    Args:
        supervisor: Configured supervisor whose workers are started here.
        shutdown_timeout_seconds: Budget for teardown when no signal set one.

    Raises:
        Exception: Startup, worker or teardown failure.
        TimeoutError: If workers do not stop within the shutdown budget.
    """
    stop_requested = threading.Event()
    handlers: dict[signal.Signals, Any] = {}
    shutdown_deadline: float | None = None

    def request_stop(signum: int, frame: FrameType | None) -> None:
        nonlocal shutdown_deadline
        if shutdown_deadline is None:
            shutdown_deadline = time.monotonic() + shutdown_timeout_seconds
        stop_requested.set()
        supervisor.request_shutdown()

    try:
        for sig in (signal.SIGINT, signal.SIGTERM):
            handlers[sig] = signal.getsignal(sig)
            signal.signal(sig, request_stop)
        supervisor.start()
        while not stop_requested.wait(0.1):
            pass
    finally:
        if shutdown_deadline is None:
            shutdown_deadline = time.monotonic() + shutdown_timeout_seconds
        try:
            supervisor.stop(deadline=shutdown_deadline)
        finally:
            for sig, handler in handlers.items():
                signal.signal(sig, handler)


def main(argv: list[str] | None = None) -> int:
    """Run the supervisor CLI and return a process exit status.

    Args:
        argv: Command-line arguments without program name.

    Returns:
        Zero on clean stop, one for runtime failures during start or teardown.
        Invalid configuration raises ``SystemExit`` with code two.
    """
    cfg = load_config(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    supervisor = StreamSupervisor(
        StaticConfigResolver(cfg.streams),
        bridge_factory=lambda spec: Bridge(bridge_config_for_spec(cfg, spec)),
        shutdown_timeout_seconds=cfg.shutdown_timeout_seconds,
    )
    try:
        run_supervisor(
            supervisor,
            shutdown_timeout_seconds=cfg.shutdown_timeout_seconds,
        )
    except Exception:
        logger.exception("Supervisor failed")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
