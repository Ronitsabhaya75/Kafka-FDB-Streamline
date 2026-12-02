"""Production CLI: one pod of the pool, with process-manager exit codes."""

import argparse
import logging
import os
import re
import signal
import threading
import time
from collections.abc import Callable
from types import FrameType
from typing import Any

from fdb_kafka_bridge.bridge.config import BridgeConfig, from_dict
from fdb_kafka_bridge.bridge.events import log_event
from fdb_kafka_bridge.bridge.pod import Pod, PodStartRefusedError, pod_start
from fdb_kafka_bridge.cdc.lease import Clock, SystemClock
from fdb_kafka_bridge.cdc.listener import subspace_to_key_range

logger = logging.getLogger(__name__)


def load_config(argv: list[str] | None = None) -> BridgeConfig:
    """Parse flags over environment settings into the library's validated config.

    Args:
        argv: Arguments without program name; None reads sys.argv.

    Returns:
        Configuration using FDB checkpoints by default.

    Raises:
        SystemExit: Code two for invalid arguments or settings.
    """
    parser = argparse.ArgumentParser(description="Stream FoundationDB CDC to Kafka")
    options = {
        "stream-name": ("STREAMLINE_STREAM_NAME", None, str),
        "kafka-bootstrap-servers": ("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092", str),
        "cluster-file": ("FDB_CLUSTER_FILE", None, str),
        "topic": ("KAFKA_TOPIC", None, str),
        "pod-name": ("STREAMLINE_POD_NAME", None, str),
        "transactional-id": ("STREAMLINE_TRANSACTIONAL_ID", None, str),
        "subspace-prefix": ("STREAMLINE_SUBSPACE_PREFIX", None, str),
        "checkpoint-path": (
            "STREAMLINE_CHECKPOINT_PATH",
            "fdb-kafka-bridge/checkpoints",
            str,
        ),
        "checkpoint-timeout-s": ("STREAMLINE_CHECKPOINT_TIMEOUT_S", "5", float),
        "checkpoint-retry-limit": ("STREAMLINE_CHECKPOINT_RETRY_LIMIT", "10", int),
        "flush-timeout-s": ("STREAMLINE_FLUSH_TIMEOUT_S", "5", float),
        "shutdown-timeout-s": ("STREAMLINE_SHUTDOWN_TIMEOUT_S", "20", float),
        "ack-timeout-s": ("STREAMLINE_ACK_TIMEOUT_S", "5", float),
        "proxy-consume-poll-timeout-s": ("CDC_PROXY_CONSUME_POLL_TIMEOUT", "5", float),
        "max-record-bytes": ("STREAMLINE_MAX_RECORD_BYTES", None, int),
    }
    helps = {
        "pod-name": "Display name of this pod (default: host name)",
        "transactional-id": "Removed: a config error (see FAILOVER-SPEC Kafka fencing)",
    }
    for flag, (env, default, converter) in options.items():
        parser.add_argument(
            f"--{flag}",
            default=os.environ.get(env, default),
            type=converter,
            help=(
                f"{helps[flag]}. Environment: {env}"
                if flag in helps
                else f"Environment: {env}"
            ),
        )
    args = parser.parse_args(argv)
    if args.stream_name is None:
        parser.error("--stream-name or STREAMLINE_STREAM_NAME is required")
    try:
        topic = args.topic if args.topic is not None else f"fdb.cdc.{args.stream_name}"
        if (
            len(topic) > 249
            or topic in (".", "..")
            or re.fullmatch(r"[a-zA-Z0-9._-]+", topic) is None
        ):
            raise ValueError(
                "Invalid Kafka topic; use --topic for non-ASCII stream names"
            )
        cdc: dict[str, Any] = {
            "stream_name": args.stream_name,
            "max_record_bytes": args.max_record_bytes,
            "checkpoint_path": args.checkpoint_path.split("/"),
            "checkpoint_timeout_seconds": args.checkpoint_timeout_s,
            "checkpoint_retry_limit": args.checkpoint_retry_limit,
            "ack_timeout_seconds": args.ack_timeout_s,
            "proxy_consume_poll_timeout_seconds": args.proxy_consume_poll_timeout_s,
        }
        if args.subspace_prefix is not None:
            prefix = args.subspace_prefix
            raw = (
                bytes.fromhex(prefix[2:])
                if prefix.startswith("0x")
                else prefix.encode()
            )
            cdc["begin_key"], cdc["end_key"] = subspace_to_key_range(raw)
        kafka: dict[str, Any] = {
            "bootstrap_servers": args.kafka_bootstrap_servers,
            "topic": topic,
        }
        # Presence alone is the error, so forward it only when set.
        if args.transactional_id is not None:
            kafka["transactional_id"] = args.transactional_id
        return from_dict(
            {
                "fdb": {"cluster_file": args.cluster_file},
                "cdc": cdc,
                "kafka": kafka,
                "pipeline": {
                    "flush_timeout_seconds": args.flush_timeout_s,
                    "shutdown_timeout_seconds": args.shutdown_timeout_s,
                },
                "pod": {"name": args.pod_name},
            }
        )
    except (ValueError, TypeError) as exc:
        parser.error(str(exc))


def run_pod(
    config: BridgeConfig,
    *,
    clock: Clock | None = None,
    start: Callable[..., Any] = pod_start,
    pod_factory: Callable[..., Any] = Pod,
) -> int:
    """Start this pod and run its loop, with SIGTERM/SIGINT handling.

    Pod start runs on a worker thread: its FDB calls have no timeout and would
    otherwise keep the main thread from honouring a signal. A signal during start
    waits for it at most ``shutdown_timeout_seconds`` and exits 0.

    Args:
        config: Validated config.
        clock: Time source for the pod; defaults to the system clock.
        start: ``pod_start``-compatible function.
        pod_factory: ``Pod``-compatible constructor.

    Returns:
        0 after a shutdown, 1 after a pod-level thread died, 3 if start refused.
    """
    clock = SystemClock() if clock is None else clock
    stop = threading.Event()
    pods: list[Any] = []
    stop_at: list[float] = []
    result: list[Any] = []
    handlers: dict[signal.Signals, Any] = {}

    def request_stop(signum: int, frame: FrameType | None) -> None:
        if not stop_at:
            stop_at.append(time.monotonic())
        stop.set()
        if pods:
            pods[0].request_stop()

    def run_start() -> None:
        try:
            result.append(start(config, clock=clock, stop=stop))
        except BaseException as exc:
            result.append(exc)

    try:
        for sig in (signal.SIGINT, signal.SIGTERM):
            handlers[sig] = signal.getsignal(sig)
            signal.signal(sig, request_stop)
        worker = threading.Thread(target=run_start, name="pod-start", daemon=True)
        worker.start()
        budget = config.pipeline.shutdown_timeout_seconds
        while worker.is_alive():
            if stop_at and time.monotonic() >= stop_at[0] + budget:
                logger.warning("Pod start did not stop within the shutdown budget")
                log_event("pod_exit", code=0, reason="shutdown")
                return 0
            worker.join(0.1)
        outcome = result[0]
        if isinstance(outcome, PodStartRefusedError):
            logger.error("Pod start refused: %s", outcome)
            log_event("pod_exit", level=logging.ERROR, code=3, reason=outcome.reason)
            return 3
        if isinstance(outcome, BaseException):
            log_event(
                "pod_thread_died",
                level=logging.ERROR,
                exc_info=outcome,
                thread="pod",
                error=outcome,
            )
            log_event("pod_exit", level=logging.ERROR, code=1, reason="thread_died")
            return 1
        if outcome is None:
            log_event("pod_exit", code=0, reason="shutdown")
            return 0
        pods.append(pod_factory(config, outcome, clock=clock))
        # A signal before the append above found no pod to stop.
        if stop.is_set():
            pods[0].request_stop()
        return int(pods[0].run())
    finally:
        for sig, handler in handlers.items():
            signal.signal(sig, handler)


def main(argv: list[str] | None = None) -> int:
    """Run one pod and return a process-manager-compatible status.

    Args:
        argv: Command-line arguments without program name.

    Returns:
        0 on a clean stop (including a SIGTERM release), 1 when a pod-level thread
        died or the pod failed unexpectedly, 3 when pod start refused (FDB open
        failure or checkpoint overlap). Invalid configuration raises SystemExit
        with code 2. Stream-level conditions never reach here: they block, drop or
        release the stream's tenure.
    """
    config = load_config(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s"
    )
    try:
        return run_pod(config)
    except Exception:
        logger.exception("Pod failed")
        return 1
