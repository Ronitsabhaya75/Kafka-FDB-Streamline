# Multi-stream supervisor specification

`fdb_kafka_bridge.bridge` can run one autonomous `Bridge` per native CDC stream
inside a single process. Per-stream stop-and-wait is unchanged; service throughput
scales by concurrent independent streams.

```
SupervisorConfig / streamline-supervisor --config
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
        ├── Worker A → Bridge(config_A) → thread
        ├── Worker B → Bridge(config_B) → thread
        └── Worker C → Bridge(config_C) → thread
```

Design history: [`superpowers/specs/2026-12-01-multi-stream-supervisor-design.md`](superpowers/specs/2026-12-01-multi-stream-supervisor-design.md).

---

## StreamSpec

Frozen fields:

| Field | Meaning |
|-------|---------|
| `source_id` | Stable source identity (cluster / tenant / directory root id) |
| `stream_name` | Native CDC stream name (also Kafka partition key via Bridge) |
| `begin_key` / `end_key` | Half-open CDC range `[begin, end)` |
| `topic` | Kafka topic for that worker |
| `cursor_file` **xor** `checkpoint_path` | Durable cursor identity for that stream only |
| `transactional_id` | Optional; must be unique across workers when set |
| `max_record_bytes` | Optional per-stream record budget |

Validation (`validate_stream_specs`):

- Unique `(source_id, stream_name)` and unique `stream_name`
- Unique non-`None` `transactional_id` values
- No overlapping ranges across all specs, regardless of `source_id` (one supervisor
  talks to one FDB cluster, so `source_id` is a label, not an isolation boundary)
- Unique non-empty `cursor_file` paths (compared after `os.path.abspath`)
- Exactly one of `cursor_file` / `checkpoint_path`

---

## Resolver

`StreamResolver.resolve() -> Sequence[StreamSpec]`.

`StaticConfigResolver` validates and returns a tuple copy. Directory Layer discovery
is a future implementation of the same protocol; the supervisor does not depend on
directory APIs directly.

---

## Supervisor lifecycle

- **Start:** resolve → validate → for each spec build a `Bridge` via
  `bridge_factory(spec)`, `start()`, spawn `bridge-worker-{stream_name}` running
  `run()`. Any failure rolls back already-started workers and fails start.
- **Add / remove:** `add_worker` / `remove_worker` against the live registry with the
  same validation rules. In-flight starts are cancelled or waited out under the
  shared shutdown budget.
- **Runtime permanent failure:** that worker becomes `UNHEALTHY`; siblings keep
  running; aggregate `ready` is false.
- **Shutdown:** one absolute deadline for `request_shutdown` / `stop` / joins across
  all workers (SIGINT/SIGTERM via `streamline-supervisor`).
- **Timed-out teardown:** if `bridge.stop` raises `TimeoutError` or the worker thread
  outlives the deadline, the worker stays registered as `unhealthy`, so the stream
  cannot be re-added while its listener, producer or transactional id may still be
  live. Retry `remove_worker` / `stop` to finish teardown.

Single-stream `streamline-daemon` is unchanged.

---

## Health

`SupervisorHealth`:

- Per worker: `source_id`, `stream_name`, `WorkerState`
  (`starting` | `running` | `unhealthy` | `stopped`), optional error string
- Aggregate: `running_count`, `unhealthy_count`, `ready`
  (`ready` iff there is at least one worker and every worker is `running`)

In-process API only for 0.2.0 (no HTTP).

CLI (`streamline-supervisor --config PATH.json`): exit `0` clean stop, `1` runtime
failure, `2` bad config (`SystemExit`). Remaining up while degraded is not itself an
exit; operators observe `health()`.

---

## Ordering and sizing

- **Intra-stream:** Kafka partition key remains the stream name; ordering within a
  stream is preserved as today.
- **Inter-stream:** no global order across independent streams.
- **Resources:** about one thread, one CDC listener, one Kafka producer, and one
  checkpoint identity per stream. Prefer a shared FDB client when safe; otherwise
  document one client per worker.

---

## Config sketch

```json
{
  "fdb": {"api_version": 800, "cluster_file": null},
  "kafka_bootstrap_servers": "localhost:9092",
  "pipeline": {"flush_timeout_seconds": 10.0},
  "shutdown_timeout_seconds": 20.0,
  "streams": [
    {
      "source_id": "src",
      "stream_name": "s1",
      "begin_key": "61",
      "end_key": "6d",
      "topic": "t1",
      "cursor_file": "/tmp/c1.json"
    }
  ]
}
```

`bridge_config_for_spec` maps each stream into an isolated `BridgeConfig`. The
supervisor's `shutdown_timeout_seconds` is used as each bridge's
`pipeline.shutdown_timeout_seconds`; global stop still passes one absolute deadline.
