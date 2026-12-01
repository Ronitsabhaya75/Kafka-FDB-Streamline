"""Helpers for the sustained concurrent CDC demo mode.

Pure functions for backlog / catch-up math so unit tests need no FDB or Kafka.
"""

from __future__ import annotations

import math
import threading
from collections.abc import Sequence
from dataclasses import dataclass, field


def default_max_backlog(target_rate: float) -> int:
    """Return the documented soft lag threshold for a target write rate.

    Uses five seconds of target throughput, floored at 1000 mutations, so a
    quiet demo still has headroom for CDC reply batching.

    Args:
        target_rate: Target mutations per second (0 means unthrottled).

    Returns:
        Soft maximum for ``written - published`` during the write window.
    """
    rate = max(float(target_rate), 0.0)
    return max(int(rate * 5), 1000)


def mutation_backlog(*, written: int, published: int) -> int:
    """Return in-flight mutations (committed but not yet published by the bridge).

    Args:
        written: Mutations committed to FoundationDB.
        published: Mutations the bridge reports as published to Kafka.

    Returns:
        Non-negative backlog count.
    """
    return max(0, int(written) - int(published))


def caught_up(*, written: int, published: int) -> bool:
    """Return whether the bridge has published at least every written mutation.

    ``written`` and ``published`` count workload mutations only. Seed
    ``SET_VALUE`` keys committed before CDC registration are outside both
    counters, so they cannot make this true before the workload is published.

    Args:
        written: Workload mutations committed to FoundationDB.
        published: Workload mutations the bridge reports as published to Kafka.

    Returns:
        True when backlog is zero and at least one mutation was written.
    """
    return written > 0 and published >= written


def seed_index_horizon(
    *,
    count_cap: int | None,
    target_rate: float,
    duration: float,
    chunk_size: int,
) -> int:
    """Return how many workload indexes to seed before CDC registration.

    Clear-range ops need a key inside the range. Those seeds are ``SET_VALUE``
    mutations. Committed after the stream exists, they are published but not
    counted in ``written``, so catch-up can succeed early and the verifier
    sees a set where it expects a clear. Seeding this prefix beforehand keeps
    them out of Kafka.

    Args:
        count_cap: Hard write cap, or None for a duration-bounded run.
        target_rate: Target mutations per second. Zero means unthrottled.
        duration: Writer window in seconds.
        chunk_size: Mutations per commit. Included once so a chunk that starts
            just before the deadline is still inside the seeded prefix.

    Returns:
        Exclusive end index to seed, or 0 when the write set is unbounded.
    """
    if count_cap is not None:
        return count_cap
    if target_rate > 0 and duration > 0:
        return int(target_rate * duration) + max(int(chunk_size), 0)
    return 0


def cursor_version_lag(*, writer_version: int, consumed_version: int) -> int:
    """Return FoundationDB versions between the writer and the bridge cursor.

    Same difference the end-to-end benchmark samples:
    ``max(0, last_committed_version - last_consumed_version)``. This is cursor
    lag, not the ``written - published`` mutation backlog.

    Args:
        writer_version: Latest version the writer committed. Non-positive means
            no commit has completed.
        consumed_version: Bridge listener ``last_consumed_version``.

    Returns:
        Non-negative version lag.
    """
    if writer_version <= 0:
        return 0
    return max(0, int(writer_version) - int(consumed_version))


def nearest_rank_percentile(samples: Sequence[float], pct: float) -> float:
    """Return the nearest-rank percentile of ``samples``.

    Matches ``percentile`` in ``benchmarks/0.1.0v/bench_e2e.py``.

    Args:
        samples: Measured values. Order does not matter.
        pct: Percentile in the range 0 to 100.

    Returns:
        The selected sample, or NaN when ``samples`` is empty.
    """
    if not samples:
        return float("nan")
    ordered = sorted(samples)
    rank = max(0, min(len(ordered) - 1, math.ceil(pct / 100 * len(ordered)) - 1))
    return ordered[rank]


@dataclass
class SustainedStats:
    """Accumulated stats for one sustained demo run.

    Attributes:
        written: Mutations committed by the writer.
        published: Bridge-reported published mutations at last sample.
        batches_acked: Bridge-reported CDC acknowledgements at last sample.
        max_backlog: Peak ``written - published`` observed while writing.
        write_duration_seconds: Wall time of the writer loop.
        catchup_seconds: Wall time from writer stop until backlog cleared.
        e2e_seconds: Wall time from writer start through verification.
        monitor_sample_intervals: Seconds between monitor samples where both
            written and published advanced (not Kafka produce RTT).
        current_cursor_lag: Latest writer-commit version minus bridge cursor.
        max_cursor_lag: Peak cursor-version lag observed while sampling.
        delivery_latency_ms: Commit-start to post-ack cursor checkpoint, in
            milliseconds. One sample per committed version.
    """

    written: int = 0
    published: int = 0
    batches_acked: int = 0
    max_backlog: int = 0
    write_duration_seconds: float = 0.0
    catchup_seconds: float = 0.0
    e2e_seconds: float = 0.0
    monitor_sample_intervals: list[float] = field(default_factory=list)
    current_cursor_lag: int = 0
    max_cursor_lag: int = 0
    delivery_latency_ms: list[float] = field(default_factory=list)

    def sample_cursor_lag(self, lag: int) -> int:
        """Record a cursor-version lag sample and update the peak.

        Args:
            lag: Non-negative version distance from the bridge cursor.

        Returns:
            The lag stored as the current sample.
        """
        current = max(0, int(lag))
        self.current_cursor_lag = current
        if current > self.max_cursor_lag:
            self.max_cursor_lag = current
        return current

    def sample_backlog(self, *, written: int, published: int) -> int:
        """Record a backlog sample and update the peak.

        Args:
            written: Current committed mutation count.
            published: Current bridge published count.

        Returns:
            The backlog at this sample.
        """
        backlog = mutation_backlog(written=written, published=published)
        self.written = written
        self.published = published
        if backlog > self.max_backlog:
            self.max_backlog = backlog
        return backlog


class CommitLatencyTracker:
    """Commit-start to Kafka-ack latencies, observed at the cursor checkpoint.

    The bridge persists ``last_consumed_version`` only after the Kafka flush
    or transactional commit succeeds. A checkpoint at or beyond a commit
    version is that commit's ack. Callers poll the cursor file, so a sample
    is late by up to one poll interval.
    """

    def __init__(self) -> None:
        """Create an empty tracker."""
        self._lock = threading.Lock()
        self._pending: dict[int, int] = {}
        self._samples_ms: list[float] = []

    def note_commit(self, version: int, started_ns: int) -> None:
        """Remember when a commit began.

        Args:
            version: FoundationDB version returned by the commit.
            started_ns: ``time.time_ns()`` taken before the commit, so the
                sample includes FoundationDB commit time.
        """
        with self._lock:
            self._pending[int(version)] = int(started_ns)

    def observe_checkpoint(self, cursor_version: int, now_ns: int) -> None:
        """Record latency for every commit the checkpoint now covers.

        Args:
            cursor_version: ``last_consumed_version`` just read from the cursor.
            now_ns: Observation time in nanoseconds.
        """
        with self._lock:
            covered = [
                version for version in self._pending if version <= cursor_version
            ]
            for version in covered:
                started_ns = self._pending.pop(version)
                self._samples_ms.append((now_ns - started_ns) / 1_000_000)

    def snapshot_ms(self) -> list[float]:
        """Return recorded latencies in milliseconds.

        Returns:
            A copy of the samples collected so far.
        """
        with self._lock:
            return list(self._samples_ms)
