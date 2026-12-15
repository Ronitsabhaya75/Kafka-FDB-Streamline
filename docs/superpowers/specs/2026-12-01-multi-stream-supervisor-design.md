# Concurrent Multi-Stream Supervisor & Worker Registry

Date: 2026-12-01  
Trello: [#76](https://trello.com/c/3zkeC9D4/76-020-core-streaming-concurrent-multi-stream-supervisor-worker-registry)  
Branch: `feature/multi-stream-supervisor` (cut from `main`; `develop` does not exist yet)

## Goal

Scale bridge throughput by running one isolated `Bridge` worker per native CDC stream inside a single process, without relaxing the per-stream stop-and-wait invariant:

```
consume one CDC reply
→ serialize every record
→ confirm Kafka delivery
→ persist the cursor
→ acknowledge FoundationDB
```

Service-level concurrency comes from independent streams, not from overlapping unacknowledged replies on one stream.

## Decisions

| Topic | Choice |
|-------|--------|
| Runtime permanent worker failure | Isolate that worker (`unhealthy`); siblings keep running; aggregate readiness degraded |
| Startup / registration failure | Fail the whole supervisor start; tear down any workers already started |
| Stream discovery | Explicit config now + `StreamResolver` protocol; Directory Layer implements later |
| Worker implementation | One existing `Bridge` instance per stream (thread running `Bridge.run()`) |
| Duplicate / overlapping specs | Always reject (identity duplicates and overlapping CDC ranges); no unsafe opt-in in 0.2.0 |
| Process model | In-process thread supervisor (not subprocess-per-stream, not asyncio orchestration) |

## Out of scope

- Multiple consumers for the same native CDC stream
- Multiple outstanding unacknowledged replies on one stream
- Cross-stream total ordering
- Dynamic child-directory reconciliation
- Active/passive leader leasing across separate bridge processes
- HTTP health endpoints (in-process health snapshot is enough for 0.2.0)
- Configurable fail-closed policy (can add later if ops needs it)

## Architecture

```
SupervisorConfig / CLI
        │
        ▼
StreamResolver (Protocol)
  └── StaticConfigResolver  (DirectoryLayerResolver later)
        │
        ▼
StreamSupervisor
  ├── WorkerRegistry  key = (source_id, stream_name)
  ├── overlap / duplicate guard
  └── global shutdown deadline
        │
        ├── WorkerHandle A  →  Bridge(config_A)  →  thread run()
        ├── WorkerHandle B  →  Bridge(config_B)  →  thread run()
        └── WorkerHandle C  →  Bridge(config_C)  →  thread run()
```

### New types (under `fdb_kafka_bridge.bridge`)

- **`StreamSpec`**: `source_id`, `stream_name`, CDC range (`begin_key` / `end_key`), Kafka topic, checkpoint location (`cursor_file` or `checkpoint_path`), optional `transactional_id`, plus any per-stream overrides needed to build a `BridgeConfig`.
- **`StreamResolver`**: protocol with `resolve() -> Sequence[StreamSpec]`.
- **`StaticConfigResolver`**: first implementation over explicit supervisor config.
- **`WorkerHandle`**: owns `Bridge`, worker thread, and state (`starting` | `running` | `unhealthy` | `stopped`), plus last error if any.
- **`WorkerRegistry`**: supervisor-owned map keyed by stable `(source_id, stream_name)`; enforces at most one active worker per native stream identity.
- **`StreamSupervisor`**: validates specs, starts/adds/removes workers, aggregates health, coordinates bounded global shutdown.
- **`SupervisorConfig`**: shared FDB / Kafka / pipeline defaults, global `shutdown_timeout_seconds`, and the explicit stream list (or resolver wiring).

Single-stream CLI remains unchanged. The supervisor is an additive entrypoint.

## Lifecycle

### Start

1. Resolver returns `StreamSpec`s.
2. Supervisor validates:
   - unique `(source_id, stream_name)`
   - unique native stream identity (`stream_name` for now; stronger identity wiring when available)
   - no overlapping half-open CDC ranges `[begin_key, end_key)` across all specs, regardless of `source_id` (one supervisor talks to one FDB cluster)
   - unique non-empty `cursor_file` paths (normalized)
   - unique non-empty `transactional_id` values when transactional mode is used
3. For each spec: build `BridgeConfig` → `Bridge.start()` → spawn thread for `Bridge.run()` → register handle as `running`.
4. Any failure in this phase stops and joins already-started workers, then fails supervisor start. No half-up process.

### Steady state

- Each thread runs its own consume → produce → checkpoint → ack loop.
- No shared mutable delivery or cursor state across workers.
- Kafka partition key remains the stream name (intra-stream ordering only).
- Do not claim global ordering across independent streams.

### Runtime permanent failure

- Worker thread exits or marks the handle `unhealthy`.
- Supervisor does **not** stop sibling workers.
- Aggregate health reports degraded / not ready while any required worker is unhealthy, including which streams are still up.

### Dynamic add / remove

- `add_worker(spec)`: validate against the live registry, then start and register.
- `remove_worker(key)`: stop that `Bridge` under a share of the remaining global budget (or a documented per-call timeout), join its thread, drop from registry. If teardown times out the worker stays registered as `unhealthy` (no re-add of that identity) until a retry completes.
- 0.2.0 does not require a config file watcher; add/remove via supervisor API is enough.

### Global shutdown (SIGINT / SIGTERM)

1. Stop scheduling new adds.
2. Request stop on every worker under **one** global deadline (do not stack per-worker budgets).
3. Join all worker threads; raise/surface timeout if any worker overruns.

## Errors and health

| Class | Supervisor behavior |
|-------|---------------------|
| Config / duplicate / overlap at start or `add_worker` | Reject; start fails or add raises; no partial register |
| Rebuild / retryable inside one `Bridge` | Unchanged; local to that worker |
| Permanent / terminal on one worker | Mark `unhealthy`; siblings keep running |
| Process signal | Global stop under one deadline |

**Health snapshot** (in-process API):

- Per worker: `source_id`, `stream_name`, state, last error (if any)
- Aggregate: `running_count`, `unhealthy_count`, `ready` (true iff every required worker is `running`)
- CLI: clean global stop → exit `0`; supervisor start failure → non-zero; remaining up while degraded is not itself an exit

## Resources

- Prefer one shared FDB client (or a documented factory) across workers when safe; otherwise one client per worker and document connection cost.
- One Kafka producer per worker (required for transactional ID uniqueness and delivery isolation).
- Sizing: roughly one thread, one CDC listener, one producer, and one checkpoint identity per stream.

## Testing

### Unit

- Duplicate registration and overlapping ranges rejected
- Multi-worker start registers distinct handles
- Worker startup failure rolls back already-started workers
- Isolated retry/rebuild: fault on worker A cannot ack or republish for worker B
- Permanent failure on A → A `unhealthy`, B still `running`, aggregate not ready
- Bounded global shutdown joins within deadline; hanging worker surfaces timeout
- Dynamic `add_worker` / `remove_worker`

### Live integration

At least two independent CDC streams producing concurrently. For each stream verify:

- every committed mutation appears in Kafka at least once
- sequence numbers are gap-free within each version
- every completed version ends with the correct `VersionEnd`
- checkpoints and acknowledgements never cross stream identities

### Benchmark

Compare one worker versus multiple independent workers. Report aggregate throughput, per-stream lag, Kafka latency, and catch-up time under `benchmarks/` (0.2.0 slice). Document sizing limits and intra- vs inter-stream concurrency.

## Documentation deliverables

- This design spec
- Supervisor contract section or dedicated bridge supervisor spec, linked from `docs/INDEX.md`
- Notes on Directory Layer as a future `StreamResolver` implementation

## Branching and open PRs

Cut `feature/multi-stream-supervisor` from current `main`. Per `docs/conventions.md`, PRs target `main` until `develop` exists.

Open PRs considered while basing this work:

| PR | Author | Relevance |
|----|--------|-----------|
| [#49](https://github.com/Ronitsabhaya75/Kafka-FDB-Streamline/pull/49) protobuf / serialization (approved) | Ronit | Likely to merge soon; little bridge overlap. Rebase after merge if `docs/INDEX.md` or shared imports conflict. |
| [#48](https://github.com/Ronitsabhaya75/Kafka-FDB-Streamline/pull/48) sustained demo | Meet | Separate demo track; do **not** base supervisor work on that branch. |
| [#40](https://github.com/Ronitsabhaya75/Kafka-FDB-Streamline/pull/40) README | Ronit | Docs only; ignore for supervisor code. |
| [#43](https://github.com/Ronitsabhaya75/Kafka-FDB-Streamline/pull/43) docs sync (conflicting) | Robbie | Watch `docs/INDEX.md` conflicts only. |
| [#52](https://github.com/Ronitsabhaya75/Kafka-FDB-Streamline/pull/52) resume stop-signal fix | `ayushkum593` | Outside core team; changes requested; stale. Do **not** base on or block for this PR. If its CDC shutdown fix is still needed later, revisit as a separate cherry-pick/review. |

Supervisor implementation should stay focused on `bridge/` supervisor types and tests. Avoid drive-by coupling to serialization or demo PRs.
