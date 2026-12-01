# Multi-Stream Supervisor & Worker Registry Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Run one isolated `Bridge` worker per native CDC stream concurrently inside one process, with a typed stream registry, overlap rejection, degraded health on permanent worker failure, and one bounded global shutdown.

**Architecture:** Explicit `StreamSpec`s come from a `StreamResolver` (`StaticConfigResolver` first). `StreamSupervisor` validates specs, owns a `WorkerRegistry`, starts one `Bridge` + thread per stream via an injectable factory, isolates runtime permanent failures, and stops every worker under one global deadline.

**Tech Stack:** Python 3.12, existing `Bridge` / `BridgeConfig`, `threading`, `pytest`, ruff/black via pre-commit.

## Global Constraints

- Preserve per-stream stop-and-wait: never poll another reply on the same stream while one reply is unacknowledged.
- One active worker per native stream identity; reject duplicate `(source_id, stream_name)`, duplicate `stream_name`, overlapping `[begin_key, end_key)`, and duplicate non-empty `transactional_id`.
- Runtime permanent failure → mark that worker `unhealthy`; siblings keep running; aggregate `ready=False`.
- Startup / `add_worker` failure → roll back partial starts; no half-up supervisor.
- Single-stream CLI stays unchanged; supervisor is additive.
- Follow `docs/conventions.md` and `AGENTS.md` (type hints, Google docstrings, pre-commit).
- Do not base on or wait for PR #52 (`ayushkum593`); rebase later if team PRs (#49) collide on `docs/INDEX.md`.
- Spec: `docs/superpowers/specs/2026-12-01-multi-stream-supervisor-design.md`.

## File Structure

| File | Responsibility |
|------|----------------|
| `src/fdb_kafka_bridge/bridge/stream_spec.py` | `StreamSpec`, registry key, overlap/duplicate validators |
| `src/fdb_kafka_bridge/bridge/resolver.py` | `StreamResolver` protocol + `StaticConfigResolver` |
| `src/fdb_kafka_bridge/bridge/supervisor.py` | Worker state/handle/registry, `StreamSupervisor`, health snapshot |
| `src/fdb_kafka_bridge/bridge/supervisor_config.py` | `SupervisorConfig`, dict parse, `bridge_config_for_spec` |
| `src/fdb_kafka_bridge/bridge/__init__.py` | Export new public types |
| `src/fdb_kafka_bridge/bridge/supervisor_cli.py` | Additive multi-stream CLI entry |
| `tests/bridge/test_stream_spec.py` | Spec + validation unit tests |
| `tests/bridge/test_resolver.py` | Static resolver tests |
| `tests/bridge/test_supervisor.py` | Supervisor lifecycle/health/shutdown unit tests |
| `tests/bridge/test_supervisor_config.py` | Config parse + BridgeConfig mapping |
| `tests/bridge/test_supervisor_cli.py` | CLI wiring smoke tests |
| `docs/SUPERVISOR-SPEC.md` | Public contract |
| `docs/INDEX.md` | Index row for supervisor spec |

---

### Task 1: StreamSpec and validation

**Files:**
- Create: `src/fdb_kafka_bridge/bridge/stream_spec.py`
- Test: `tests/bridge/test_stream_spec.py`

**Interfaces:**
- Produces:
  - `StreamKey = tuple[str, str]`  # `(source_id, stream_name)`
  - `@dataclass(frozen=True, slots=True) class StreamSpec` with fields: `source_id: str`, `stream_name: str`, `begin_key: bytes`, `end_key: bytes`, `topic: str`, `cursor_file: str | None = None`, `checkpoint_path: tuple[str, ...] | None = None`, `transactional_id: str | None = None`, `max_record_bytes: int | None = None`
  - `def stream_key(spec: StreamSpec) -> StreamKey`
  - `def validate_stream_spec(spec: StreamSpec) -> None`  # raises `ValueError`
  - `def validate_stream_specs(specs: Sequence[StreamSpec]) -> None`  # identity, stream_name, transactional_id, range overlap

**Notes:** Ranges are half-open `[begin_key, end_key)`. Both keys required and `begin_key < end_key`. Exactly one of `cursor_file` / `checkpoint_path` required. Non-empty stripped `source_id`, `stream_name`, `topic`. Overlap: two ranges overlap iff `a.begin_key < b.end_key and b.begin_key < a.end_key`.

- [ ] **Step 1: Write failing tests** in `tests/bridge/test_stream_spec.py`

```python
"""Unit tests for StreamSpec validation and overlap rejection."""

from __future__ import annotations

import pytest

from fdb_kafka_bridge.bridge.stream_spec import (
    StreamSpec,
    stream_key,
    validate_stream_spec,
    validate_stream_specs,
)


def _spec(**overrides: object) -> StreamSpec:
    base = dict(
        source_id="src",
        stream_name="s1",
        begin_key=b"a",
        end_key=b"b",
        topic="t1",
        cursor_file="/tmp/c1.json",
        checkpoint_path=None,
        transactional_id=None,
        max_record_bytes=None,
    )
    base.update(overrides)
    return StreamSpec(**base)  # type: ignore[arg-type]


def test_stream_key() -> None:
    assert stream_key(_spec()) == ("src", "s1")


def test_validate_rejects_empty_source_id() -> None:
    with pytest.raises(ValueError, match="source_id"):
        validate_stream_spec(_spec(source_id=" "))


def test_validate_rejects_missing_checkpoint_and_cursor() -> None:
    with pytest.raises(ValueError, match="cursor_file|checkpoint_path"):
        validate_stream_spec(_spec(cursor_file=None, checkpoint_path=None))


def test_validate_rejects_both_checkpoint_and_cursor() -> None:
    with pytest.raises(ValueError, match="cursor_file|checkpoint_path"):
        validate_stream_spec(
            _spec(cursor_file="/tmp/c.json", checkpoint_path=("ckpt", "s1"))
        )


def test_validate_specs_rejects_duplicate_keys() -> None:
    with pytest.raises(ValueError, match="duplicate"):
        validate_stream_specs([_spec(), _spec(topic="other")])


def test_validate_specs_rejects_duplicate_stream_name() -> None:
    with pytest.raises(ValueError, match="stream_name"):
        validate_stream_specs(
            [_spec(), _spec(source_id="other", topic="t2", cursor_file="/tmp/c2.json")]
        )


def test_validate_specs_rejects_overlapping_ranges() -> None:
    a = _spec(stream_name="a", begin_key=b"a", end_key=b"m", cursor_file="/tmp/a.json")
    b = _spec(
        source_id="src",
        stream_name="b",
        begin_key=b"k",
        end_key=b"z",
        topic="t2",
        cursor_file="/tmp/b.json",
    )
    with pytest.raises(ValueError, match="overlap"):
        validate_stream_specs([a, b])


def test_validate_specs_rejects_duplicate_transactional_id() -> None:
    a = _spec(transactional_id="tx", cursor_file="/tmp/a.json")
    b = _spec(
        stream_name="s2",
        begin_key=b"m",
        end_key=b"z",
        topic="t2",
        cursor_file="/tmp/b.json",
        transactional_id="tx",
    )
    with pytest.raises(ValueError, match="transactional_id"):
        validate_stream_specs([a, b])


def test_validate_specs_accepts_disjoint() -> None:
    a = _spec(cursor_file="/tmp/a.json")
    b = _spec(
        stream_name="s2",
        begin_key=b"m",
        end_key=b"z",
        topic="t2",
        cursor_file="/tmp/b.json",
        transactional_id="tx-2",
    )
    validate_stream_specs([a, b])
```

- [ ] **Step 2: Run tests — expect fail**

Run: `pytest tests/bridge/test_stream_spec.py -v`  
Expected: import / collection failure (`ModuleNotFoundError` or similar)

- [ ] **Step 3: Implement `stream_spec.py`**

Implement frozen `StreamSpec`, `stream_key`, `validate_stream_spec`, `validate_stream_specs` per Interfaces and Notes. Use clear `ValueError` messages including the conflicting identities.

- [ ] **Step 4: Run tests — expect pass**

Run: `pytest tests/bridge/test_stream_spec.py -v`  
Expected: all PASS

- [ ] **Step 5: Commit**

```bash
git add src/fdb_kafka_bridge/bridge/stream_spec.py tests/bridge/test_stream_spec.py
git commit -m "$(cat <<'EOF'
feat(bridge): add StreamSpec validation and overlap checks

Establish typed multi-stream identity rules before the supervisor registry.
EOF
)"
```

---

### Task 2: StreamResolver and StaticConfigResolver

**Files:**
- Create: `src/fdb_kafka_bridge/bridge/resolver.py`
- Test: `tests/bridge/test_resolver.py`

**Interfaces:**
- Consumes: `StreamSpec`, `validate_stream_specs`
- Produces:
  - `class StreamResolver(Protocol): def resolve(self) -> Sequence[StreamSpec]: ...`
  - `class StaticConfigResolver: def __init__(self, specs: Sequence[StreamSpec]) -> None`
  - `StaticConfigResolver.resolve(self) -> tuple[StreamSpec, ...]`  # validates via `validate_stream_specs`, returns a tuple copy

- [ ] **Step 1: Write failing tests**

```python
"""Tests for StaticConfigResolver."""

from __future__ import annotations

import pytest

from fdb_kafka_bridge.bridge.resolver import StaticConfigResolver
from fdb_kafka_bridge.bridge.stream_spec import StreamSpec


def _spec(name: str, begin: bytes, end: bytes, cursor: str) -> StreamSpec:
    return StreamSpec(
        source_id="src",
        stream_name=name,
        begin_key=begin,
        end_key=end,
        topic=f"t-{name}",
        cursor_file=cursor,
    )


def test_resolve_returns_validated_tuple() -> None:
    specs = (
        _spec("a", b"a", b"m", "/tmp/a.json"),
        _spec("b", b"m", b"z", "/tmp/b.json"),
    )
    assert StaticConfigResolver(specs).resolve() == specs


def test_resolve_rejects_overlap() -> None:
    specs = (
        _spec("a", b"a", b"m", "/tmp/a.json"),
        _spec("b", b"k", b"z", "/tmp/b.json"),
    )
    with pytest.raises(ValueError, match="overlap"):
        StaticConfigResolver(specs).resolve()
```

- [ ] **Step 2: Run — expect fail** (`ModuleNotFoundError`)

Run: `pytest tests/bridge/test_resolver.py -v`

- [ ] **Step 3: Implement `resolver.py`**

- [ ] **Step 4: Run — expect pass**

- [ ] **Step 5: Commit**

```bash
git add src/fdb_kafka_bridge/bridge/resolver.py tests/bridge/test_resolver.py
git commit -m "$(cat <<'EOF'
feat(bridge): add StreamResolver protocol and static resolver

Provide an explicit-config stream source with a hook for Directory Layer later.
EOF
)"
```

---

### Task 3: WorkerRegistry, StreamSupervisor lifecycle and health

**Files:**
- Create: `src/fdb_kafka_bridge/bridge/supervisor.py`
- Test: `tests/bridge/test_supervisor.py`

**Interfaces:**
- Consumes: `StreamSpec`, `stream_key`, `validate_stream_spec`, `validate_stream_specs`, `StreamResolver`, `Bridge`, `BridgeConfig`
- Produces:
  - `class WorkerState(StrEnum): STARTING, RUNNING, UNHEALTHY, STOPPED`
  - `@dataclass class WorkerHealth: source_id: str; stream_name: str; state: WorkerState; error: str | None`
  - `@dataclass class SupervisorHealth: workers: tuple[WorkerHealth, ...]; running_count: int; unhealthy_count: int; ready: bool`
  - `BridgeFactory = Callable[[StreamSpec], Bridge]`
  - `class StreamSupervisor`:
    - `__init__(self, resolver: StreamResolver, *, bridge_factory: BridgeFactory, shutdown_timeout_seconds: float = 20.0) -> None`
    - `start(self) -> None`
    - `add_worker(self, spec: StreamSpec) -> None`
    - `remove_worker(self, key: StreamKey) -> None`
    - `health(self) -> SupervisorHealth`
    - `stop(self, *, deadline: float | None = None) -> None`
    - `request_shutdown(self) -> None`

**Behavior:**
- `start()`: resolve specs → validate → for each spec start worker; on failure call internal rollback stop of started workers then re-raise.
- Worker start: create Bridge via factory, `bridge.start()`, spawn daemon thread named `bridge-worker-{stream_name}` that calls `bridge.run()`; on exception set `UNHEALTHY` + store `repr(exc)`; on clean return set `STOPPED`.
- After thread is running, handle state `RUNNING`.
- `add_worker`: reject if shutting down or validation against live registry fails; then start one worker.
- `remove_worker`: stop that bridge with remaining budget, join thread, mark `STOPPED`, drop from registry.
- `stop`: set shutting-down flag; `request_shutdown` all; `bridge.stop(deadline=shared)`; join all threads before deadline; raise `TimeoutError` if any thread still alive.
- `health().ready` is True iff there is at least one worker and every worker is `RUNNING`.

**Test strategy:** inject a fake Bridge class with controllable `start`/`run`/`stop`/`request_shutdown` and optional hang on stop. Do not open real FDB/Kafka.

- [ ] **Step 1: Write failing tests** covering:
  - multi-worker start → two RUNNING handles, `ready=True`
  - duplicate `add_worker` rejected
  - overlapping `add_worker` rejected
  - factory failure on second worker rolls back first
  - worker `run()` raising → that worker `UNHEALTHY`, sibling still `RUNNING`, `ready=False`
  - `stop` joins within deadline
  - hanging `stop` raises `TimeoutError`
  - `remove_worker` drops handle
  - `add_worker` after `request_shutdown` rejected

Include a small `_FakeBridge` helper in the test module.

- [ ] **Step 2: Run — expect fail**

Run: `pytest tests/bridge/test_supervisor.py -v`

- [ ] **Step 3: Implement `supervisor.py`**

Keep registry mutations under a `threading.RLock`. Never share mutable delivery state across workers. Ensure transactional uniqueness is rechecked on `add_worker` against live specs.

- [ ] **Step 4: Run — expect pass**

- [ ] **Step 5: Commit**

```bash
git add src/fdb_kafka_bridge/bridge/supervisor.py tests/bridge/test_supervisor.py
git commit -m "$(cat <<'EOF'
feat(bridge): add concurrent multi-stream supervisor and registry

Run one Bridge thread per stream with isolated failure health and bounded shutdown.
EOF
)"
```

---

### Task 4: SupervisorConfig and BridgeConfig mapping

**Files:**
- Create: `src/fdb_kafka_bridge/bridge/supervisor_config.py`
- Test: `tests/bridge/test_supervisor_config.py`

**Interfaces:**
- Consumes: `StreamSpec`, `BridgeConfig`, `FDBConfig`, `KafkaConfig`, `PipelineConfig`, `CDCConfig`, `from_dict` patterns / constructors
- Produces:
  - `@dataclass(frozen=True, slots=True) class SupervisorConfig`: `fdb: FDBConfig`, `kafka_bootstrap_servers: str`, `pipeline: PipelineConfig`, `streams: tuple[StreamSpec, ...]`, `shutdown_timeout_seconds: float = 20.0`
  - `def supervisor_from_dict(data: dict[str, Any]) -> SupervisorConfig`
  - `def bridge_config_for_spec(supervisor: SupervisorConfig, spec: StreamSpec) -> BridgeConfig`

**Mapping rules:**
- Shared `fdb` from supervisor.
- Per-stream CDC: `stream_name`, `begin_key`, `end_key`, `cursor_file` XOR `checkpoint_path`, `max_record_bytes`.
- Kafka: shared bootstrap; per-stream `topic` and `transactional_id`.
- Pipeline from supervisor; `shutdown_timeout_seconds` on supervisor overrides `pipeline.shutdown_timeout_seconds` when building bridges so worker stop budgets stay coherent with the global deadline (set each bridge pipeline shutdown to the supervisor's remaining philosophy: use supervisor `shutdown_timeout_seconds` as each bridge's configured budget; global stop still passes one absolute deadline).

`supervisor_from_dict` shape:

```python
{
  "fdb": {"api_version": 800, "cluster_file": null},
  "kafka_bootstrap_servers": "localhost:9092",
  "pipeline": {"flush_timeout_seconds": 10.0, ...},
  "shutdown_timeout_seconds": 20.0,
  "streams": [
    {
      "source_id": "src",
      "stream_name": "s1",
      "begin_key": "61",  # hex
      "end_key": "62",
      "topic": "t1",
      "cursor_file": "/tmp/c1.json",
      "transactional_id": null
    }
  ]
}
```

Reject unknown keys. Validate streams via `validate_stream_specs`.

- [ ] **Step 1: Write failing tests** for parse success, unknown keys, overlap in streams list, and `bridge_config_for_spec` field mapping (stream name, keys, topic, transactional_id, cursor_file).

- [ ] **Step 2: Run — expect fail**

- [ ] **Step 3: Implement**

- [ ] **Step 4: Run — expect pass**

- [ ] **Step 5: Commit**

```bash
git add src/fdb_kafka_bridge/bridge/supervisor_config.py tests/bridge/test_supervisor_config.py
git commit -m "$(cat <<'EOF'
feat(bridge): parse supervisor config into per-stream BridgeConfig

Map shared defaults and explicit stream specs into isolated Bridge configs.
EOF
)"
```

---

### Task 5: Public exports + supervisor CLI

**Files:**
- Modify: `src/fdb_kafka_bridge/bridge/__init__.py`
- Create: `src/fdb_kafka_bridge/bridge/supervisor_cli.py`
- Test: `tests/bridge/test_supervisor_cli.py`
- Modify if needed: `pyproject.toml` entry points (only if package already defines console scripts; otherwise document `python -m fdb_kafka_bridge.bridge.supervisor_cli`)

**Interfaces:**
- Export: `StreamSpec`, `StreamResolver`, `StaticConfigResolver`, `StreamSupervisor`, `SupervisorHealth`, `WorkerHealth`, `WorkerState`, `SupervisorConfig`, `supervisor_from_dict`, `bridge_config_for_spec`
- CLI: `--config PATH` JSON file → `supervisor_from_dict` → `StreamSupervisor(StaticConfigResolver(cfg.streams), bridge_factory=lambda spec: Bridge(bridge_config_for_spec(cfg, spec)), shutdown_timeout_seconds=cfg.shutdown_timeout_seconds)` → signal-handled `start` + wait + `stop` under one deadline
- Exit codes aligned with single-stream CLI where practical: `0` clean stop, `1` runtime failure during start/teardown, `2` bad config (`SystemExit`)

- [ ] **Step 1: Write failing CLI tests** with tmp JSON config and fake bridge factory patched in so no FDB is required; assert start/stop called for two streams and SIGTERM path requests shutdown.

- [ ] **Step 2: Implement exports + CLI**

- [ ] **Step 3: Run** `pytest tests/bridge/test_supervisor_cli.py tests/bridge/test_supervisor.py -v`

- [ ] **Step 4: Commit**

```bash
git add src/fdb_kafka_bridge/bridge/__init__.py src/fdb_kafka_bridge/bridge/supervisor_cli.py tests/bridge/test_supervisor_cli.py
git commit -m "$(cat <<'EOF'
feat(bridge): export supervisor API and add multi-stream CLI

Provide an additive entrypoint that runs concurrent Bridge workers from JSON config.
EOF
)"
```

---

### Task 6: Supervisor contract docs

**Files:**
- Create: `docs/SUPERVISOR-SPEC.md`
- Modify: `docs/INDEX.md`

**Content must cover:** architecture diagram (text), StreamSpec fields, resolver hook, failure policy B, overlap rejection, health snapshot, global shutdown, sizing (1 thread/listener/producer/checkpoint per stream), intra- vs inter-stream ordering, Directory Layer as future resolver.

- [ ] **Step 1: Write `docs/SUPERVISOR-SPEC.md` and INDEX row**

- [ ] **Step 2: Commit**

```bash
git add docs/SUPERVISOR-SPEC.md docs/INDEX.md
git commit -m "$(cat <<'EOF'
docs: add multi-stream supervisor contract

Document concurrency model, health policy, and sizing limits for operators.
EOF
)"
```

---

### Task 7: Live integration test (two streams)

**Files:**
- Create: `tests/bridge/test_supervisor_integration.py`

**Behavior:** Skip unless live FDB+Kafka env markers/fixtures already used by other bridge integration tests (reuse the same skip pattern from `test_durable_end_to_end_integration.py` / checkpoint integration). Drive two disjoint key ranges / stream names through the supervisor (or two-spec config), publish mutations to each range, consume Kafka, assert per-stream at-least-once, gap-free sequences, VersionEnd, and no cross-stream checkpoint identity.

- [ ] **Step 1: Inspect existing integration skip/fixture patterns and mirror them**

- [ ] **Step 2: Write integration test (skip when infra missing)**

- [ ] **Step 3: Run unit suite green; run integration if env present**

Run: `pytest tests/bridge/test_stream_spec.py tests/bridge/test_resolver.py tests/bridge/test_supervisor.py tests/bridge/test_supervisor_config.py tests/bridge/test_supervisor_cli.py -v`  
Expected: PASS

- [ ] **Step 4: Commit**

```bash
git add tests/bridge/test_supervisor_integration.py
git commit -m "$(cat <<'EOF'
test(bridge): add multi-stream supervisor live integration coverage

Verify two independent CDC workers do not cross checkpoint or Kafka identities.
EOF
)"
```

---

### Task 8: Final polish

- [ ] **Step 1: Run** `pre-commit run --all-files` and fix lint
- [ ] **Step 2: Run full bridge unit tests** `pytest tests/bridge -q --ignore=tests/bridge/test_durable_end_to_end_integration.py --ignore=tests/bridge/test_checkpoint_recovery_integration.py` (adjust ignores to match existing live-only modules)
- [ ] **Step 3: Commit any lint fixes**
- [ ] **Step 4: Mark plan tasks complete in this file checkboxes if editing the plan**

---

## Spec coverage self-check

| Spec requirement | Task |
|------------------|------|
| Typed StreamSpec fields | 1, 4 |
| Resolver + static impl | 2 |
| Registry keyed by source+stream | 3 |
| Concurrent Bridge workers | 3, 5 |
| Preserve stop-and-wait / one Bridge per stream | 3 |
| No duplicate active workers | 1, 3 |
| Reject overlap | 1, 2, 3, 4 |
| Unique transactional IDs | 1, 3 |
| Isolate delivery/checkpoint state | 3, 4 (separate BridgeConfig/Bridge) |
| Permanent failure → unhealthy only | 3 |
| Orderly add/remove | 3 |
| Bounded global SIGINT/SIGTERM shutdown | 3, 5 |
| Intra-stream partition key via Bridge/stream name | existing Bridge + 4 |
| Unit tests listed in card | 1–5 |
| Live two-stream test | 7 |
| Benchmark one vs N | deferred follow-up (card item; not blocking library merge — track on Trello comment if not in this PR) |
| Docs sizing / ordering | 6 |

**Benchmark note:** Full benchmark report is card acceptance criteria; implement as a follow-up commit/PR under `benchmarks/` after the library API lands, unless time remains after Task 8.
