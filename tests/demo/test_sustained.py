"""Unit tests for sustained-demo helpers and CLI wiring (no FDB/Kafka)."""

from __future__ import annotations

import importlib
import math
import sys
from types import ModuleType

import pytest

from demo.sustained import (
    CommitLatencyTracker,
    SustainedStats,
    caught_up,
    cursor_version_lag,
    default_max_backlog,
    mutation_backlog,
    nearest_rank_percentile,
    seed_index_horizon,
)


@pytest.fixture
def run_demo(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    monkeypatch.setitem(sys.modules, "fdb", ModuleType("fdb"))
    monkeypatch.delitem(sys.modules, "demo.run_demo", raising=False)
    return importlib.import_module("demo.run_demo")


def test_default_max_backlog_scales_with_rate() -> None:
    assert default_max_backlog(500) == 2500
    assert default_max_backlog(50) == 1000  # floor
    assert default_max_backlog(0) == 1000


def test_mutation_backlog_is_non_negative() -> None:
    assert mutation_backlog(written=10, published=3) == 7
    assert mutation_backlog(written=3, published=10) == 0


def test_caught_up_requires_progress() -> None:
    assert caught_up(written=0, published=0) is False
    assert caught_up(written=5, published=4) is False
    assert caught_up(written=5, published=5) is True
    assert caught_up(written=5, published=6) is True


def test_seed_sets_do_not_count_as_workload_catchup() -> None:
    """Published seed sets must not satisfy catch-up ahead of the workload.

    Eight workload mutations plus two seed sets is ten publishes. Comparing
    that total with ten workload writes reports catch-up while two workload
    mutations are still missing. Catch-up uses the workload publish count.
    """
    workload_written = 10
    seed_sets = 2
    workload_published = 8
    assert workload_published + seed_sets >= workload_written
    assert caught_up(written=workload_written, published=workload_published) is False


def test_seed_horizon_is_fixed_before_registration() -> None:
    assert (
        seed_index_horizon(count_cap=140, target_rate=500, duration=30, chunk_size=50)
        == 140
    )
    assert (
        seed_index_horizon(count_cap=None, target_rate=500, duration=30, chunk_size=50)
        == 15_050
    )
    assert (
        seed_index_horizon(count_cap=None, target_rate=0, duration=30, chunk_size=500)
        == 0
    )


def test_cursor_version_lag_is_writer_minus_consumed() -> None:
    assert cursor_version_lag(writer_version=0, consumed_version=10) == 0
    assert cursor_version_lag(writer_version=50, consumed_version=20) == 30
    assert cursor_version_lag(writer_version=20, consumed_version=50) == 0


def test_cursor_lag_tracks_current_and_max() -> None:
    stats = SustainedStats()
    assert stats.sample_cursor_lag(12) == 12
    assert stats.sample_cursor_lag(4) == 4
    assert stats.current_cursor_lag == 4
    assert stats.max_cursor_lag == 12


def test_ack_latency_percentile_matches_nearest_rank() -> None:
    assert math.isnan(nearest_rank_percentile([], 50))
    assert nearest_rank_percentile([10.0, 30.0, 20.0], 50) == 20.0
    assert nearest_rank_percentile([10.0, 30.0, 20.0], 100) == 30.0


def test_checkpoint_covers_commit_latency_once() -> None:
    tracker = CommitLatencyTracker()
    tracker.note_commit(100, 1_000_000_000)
    tracker.observe_checkpoint(99, 1_005_000_000)
    assert tracker.snapshot_ms() == []
    tracker.observe_checkpoint(100, 1_020_000_000)
    assert tracker.snapshot_ms() == [20.0]
    tracker.observe_checkpoint(150, 1_030_000_000)
    assert tracker.snapshot_ms() == [20.0]


def test_sustained_stats_tracks_peak_backlog() -> None:
    stats = SustainedStats()
    assert stats.sample_backlog(written=100, published=40) == 60
    assert stats.sample_backlog(written=120, published=90) == 30
    assert stats.max_backlog == 60


def test_arguments_sustained_defaults(run_demo: ModuleType) -> None:
    args = run_demo._arguments(
        ["--mode", "sustained", "--duration", "12", "--target-rate", "100"]
    )
    assert args.mode == "sustained"
    assert args.duration == 12.0
    assert args.target_rate == 100.0
    assert args.seed == run_demo.DEFAULT_SEED
    assert args.catchup_timeout == run_demo.DEFAULT_CATCHUP_TIMEOUT_SECONDS
    assert args.count is None
    assert args.max_backlog is None


def test_arguments_batch_count_default_none(run_demo: ModuleType) -> None:
    args = run_demo._arguments([])
    assert args.mode == "batch"
    assert args.count is None


def test_record_mutation_count_ignores_version_ends(run_demo: ModuleType) -> None:
    from fdbkafka.cdc.v1 import mutations_pb2

    batch = mutations_pb2.FDBMutationRecord(
        batch=mutations_pb2.FDBMutationBatch(
            mutations=[
                mutations_pb2.FDBMutation(
                    version_index=mutations_pb2.FDBVersionIndex(
                        fdb_version=1, sequence_no=0
                    ),
                    single_key_mutation=mutations_pb2.FDBSingleKeyMutation(
                        key=b"k", value=b"v", mutation_type=0
                    ),
                )
            ]
        )
    )
    end = mutations_pb2.FDBMutationRecord(
        version_end=mutations_pb2.VersionEnd(fdb_version=1, total_mutations=1)
    )
    assert run_demo._record_mutation_count([batch, end]) == 1
