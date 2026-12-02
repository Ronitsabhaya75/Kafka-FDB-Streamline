# Bridge pipeline specification

The bridge module provides two complementary layers:
1. `fdb_kafka_bridge.bridge.BridgePipeline`: A single-step coordinator that processes one CDC reply: poll, produce, flush or commit, checkpoint `get_position()`, then acknowledge.
2. `fdb_kafka_bridge.bridge.Bridge`: One tenure of one stream under a claimed lease: stream checks, first consume, the run loop with error recovery and metrics, then release or drop. The `Pod` loop ([failover](FAILOVER-SPEC.md#pool-runtime)) builds one per claim.

```
FDB CDC → poll_records() → produce() × N → flush_or_raise() / commit_transaction()
        → checkpoint(get_position()) → acknowledge()
```

---

## 1. Single-Step Pipeline (`BridgePipeline`)

The single-step pipeline does not own the listener or producer lifecycle. The caller creates, starts, and closes them, and supplies the checkpoint callback.

### Partition key

Every record in a step uses one non-empty key, so the batch and its `VersionEnd` land on a single Kafka partition. Pass `partition_key`, or omit it and the pipeline uses the listener's `raw_stream_name` (else `stream_name`). An empty or missing key is rejected at construction. librdkafka's default partitioner spreads null keys across partitions.

### Idempotent mode

```
produce all records
flush_or_raise(flush_timeout_seconds)
checkpoint(get_position())
acknowledge FDB
```

`BufferError`, `KafkaException`, or `TimeoutError` closes the producer with `close(timeout=0)` and does not checkpoint or acknowledge. The zero timeout purges queued and in-flight messages at once: with `message.timeout.ms=0` a longer close waits its full timeout on an unreachable broker and eats the progress window. Because some messages may have reached the broker, downstream consumers may see duplicate records upon replay, but at-least-once is preserved because FDB is not acknowledged. The caller must replace the producer, close the listener, and resume from the last checkpoint.

### Transactional mode

```
begin_transaction
produce all records
commit_transaction   # retried while error.retriable() and not txn_requires_abort()
checkpoint(get_position())
acknowledge FDB
```

| Commit error | Action |
|--------------|--------|
| `fatal()` | `mark_fatal()`, no abort, no ack. Replace the producer and close the listener. |
| `txn_requires_abort()`, or not retriable | `abort_transaction()`, no ack. Close the listener and resume from checkpoint (producer is reusable). |
| `retriable()` within the budget | `commit_transaction()` again, unless the attempt could not finish before the `deadline` callable's time (the `Bridge` passes its progress deadline); then raise as below. |
| `retriable()` after the budget | Leave the transaction open and raise. Call `step()` again. Do not `close()` the producer: that aborts a commit which may still be finishing. |

A produce failure or non-fatal abort-required commit failure aborts the open transaction unless the error is fatal. FDB is not acknowledged. After an abort, the transactional producer remains reusable: close the listener and resume from the last checkpoint with the existing producer.

### Checkpoint and acknowledgement

`BridgePipeline(..., before_ack=None)` accepts an optional zero-argument ownership
check. It runs before every native ack attempt, including retries after a successful
checkpoint; a failure prevents that attempt. `Bridge` binds it to the FDB store's
`verify_owner()` when that backend is enabled.

`checkpoint` receives the object returned by `get_position()` and must make it durable. It runs only after Kafka delivery succeeds. If it raises, FDB is not acknowledged.

`acknowledge()` is then retried up to `ack_retries` times on `CDCRetryableError`, with `ack_retry_delay_seconds` between attempts. Nothing is re-polled or re-produced.

If the checkpoint or the acknowledgement budget fails after delivery, the next `step()` retries that phase only (`checkpoint` is not re-invoked on an ack-only retry).

### Caller responsibilities

`Bridge` follows these rules; a caller driving `BridgePipeline` directly must too.

1. Create and start the listener and producer. Call `init_transactions()` once before using a transactional producer.
2. Pass a checkpoint callback that durably stores the CDC cursor.
3. Call `step()` in a loop.
4. After an idempotent delivery failure, replace the closed producer, close the listener, and resume from the last checkpoint.
5. After a transactional abort, close the listener and resume from the last checkpoint (the transactional producer is reusable; do not close it).
6. After retriable-commit exhaustion, or a checkpoint/ack failure, call `step()` again.
7. On shutdown: check `pipeline.commit_outstanding`. If true, continue calling `step()` until the commit succeeds or raises a non-retriable error; do not close the producer while a commit is in progress. Once no commit is outstanding, close the listener and producer.
8. On a fatal producer error, replace the producer and close the listener.

---

## 2. Per-tenure `Bridge`

`fdb_kafka_bridge.bridge.Bridge` runs one tenure of one stream, configured declaratively:

### Configuration (`BridgeConfig`)

Parsed via `from_dict(data)`:
- `fdb`: `api_version` (default 800), `cluster_file` (optional path).
- `cdc`: `stream_name` (required; empty or whitespace-only is rejected), `begin_key` / `end_key` (paired hex strings or bytes, `begin_key < end_key`), `max_record_bytes` (optional; `None` derives it from the stream name, see [CDC spec](CDC-CONSUMER-SPEC.md)), `checkpoint_path` (required; tuple/list of directory-prefix components), `checkpoint_timeout_seconds` (default 5), `checkpoint_retry_limit` (default 10), `ack_timeout_seconds` (default 5), `proxy_consume_poll_timeout_seconds` (default 5; match the server knob).
- `kafka`: `bootstrap_servers`, `topic`. `transactional_id` was removed and is a config error; slice 4 adds `transactional_id_prefix` ([Kafka fencing](FAILOVER-SPEC.md#kafka-fencing)).
- `pipeline`: `flush_timeout_seconds` (default 5; bounds each flush and each transactional commit attempt; must be below the 10 s progress deadline or `from_dict` raises), `backoff_base_seconds`, `backoff_max_seconds`, `shutdown_timeout_seconds` (default 15).
- `pod`: `name` (default host name; display-only).

Unknown keys at any level raise `ValueError`, so a typo fails instead of silently falling back to a default. The removed keys `cdc.cursor_file` and `kafka.transactional_id` raise with a migration message whatever their value.

Every record is keyed by the stream name, so the record budget depends on its length. With `max_record_bytes` unset, the listener derives the largest budget that fits (`max_record_bytes_for_key`), and `from_dict` rejects the configuration if the derived or explicit budget cannot hold the stream's largest `VersionEnd` (`min_record_cap(stream_name)`: the name plus about 50 bytes, since the name is also in every record's envelope). An explicit `max_record_bytes` is rejected with `ValueError` when `max_record_bytes + len(stream_name.encode("utf-8")) + 36 > 1,000,000` (librdkafka's default `message.max.bytes`; the bridge passes no `extra_config`), since librdkafka would reject a max-size record at `produce()` ([Record size](KAFKA-PRODUCER-SPEC.md#record-size)).

### Construction and outcome

`Bridge(tenure, stream, config, *, client, store, leases, producer, producer_factory, clock)`, built on the tenure thread after the claim commits. `tenure` holds the `Lease`, the `lost` event and `last_ok_start` (written only by the renew thread); `stream` is a `StreamSpec(name, topic, key_range)`. The pod-owned `client`, `store` and `leases` are never closed by `Bridge`. `producer` is the pod's spare (or None); every later producer comes fresh from `producer_factory`, and `Bridge` closes every producer it used. In slice 3 transactional mode is reachable only by injecting a transactional `producer_factory`; `init_transactions()` runs after the claim, before the checks.

`run()` returns a `TenureOutcome(kind, reason, failed)` and never raises for a stream-level condition:

| `kind` | Meaning | `failed` |
|---|---|---|
| `released` | Release committed (`shutdown`, `runtime_failure` or `progress_deadline`) | True for `runtime_failure` and `progress_deadline` |
| `dropped` | Lease given up without a release (`fenced`, `lease_lost`, `self_drop`, `release_failed`, `budget_overrun`) | True |
| `blocked` | Owner record unreadable (`unreadable_owner`): no lease held | False |

`failed` drives the `Pod`'s re-claim cooldown and `stream_failing`. Cross-thread entry points, which never take `_step_lock`: `signal_lost(reason)` (renew thread or a fence: cancels the parked consume and purges the producer), `request_release(reason, deadline)` (SIGTERM) and `blocked_reason`.

### Error classification

[Failover error mapping](FAILOVER-SPEC.md#error-mapping) is the contract; `bridge/tenure.py` `classify()` implements it. In summary:

- **Block** (in place; the lease stays held and renewed, checks rerun every 10 s): startup check failures, sink/stream/format/regression checkpoint errors, `CDCInvalidCursorError` and 1007, oversized records (`record_too_large`), other permanent `ValueError` (`invalid_config`), a 2000 that is still ours (`foreign_consumer`).
- **Drop**: `CheckpointFencedError`, lease lost, self-drop deadline, a 2000 after the owner record moved on.
- **Release** (runtime failure): fatal Kafka errors, `init_transactions()` failure, ack retries exhausted, unlisted `CDCTerminalError` codes, the 10 s progress deadline ([what counts as progress](FAILOVER-SPEC.md#taking-and-giving-up-a-stream)).
- **Retry in place**: `CDCRetryableError`, `CheckpointWriteError` and other `CheckpointError`, retriable Kafka errors, until the progress deadline.

**Oversized record** (`KafkaException` with `MSG_SIZE_TOO_LARGE`) blocks, since a resume replays the same version and the same records. The remedy depends on where it was raised:
  - From `produce()`: librdkafka rejected one record client-side (`len(value) + len(key) + 36 > message.max.bytes`). The derived default and the config check prevent this for listener-sized records. Lower `cdc.max_record_bytes`.
  - From a delivery report (re-raised by `flush()` in idempotent mode) or from `commit_transaction()` (transactional mode: the rejection makes the transaction abortable and the commit raises the same code): the broker rejected a record batch larger than the topic `max.message.bytes`. With producer defaults librdkafka batches a reply's records up to about 1,000,000 bytes, so lowering `cdc.max_record_bytes` does not help; raise the topic `max.message.bytes` to at least 1,000,061 ([Record size](KAFKA-PRODUCER-SPEC.md#record-size)).
  - Not covered: in transactional mode, a broker rejection that arrives while the step is still producing makes the next `produce()` fail with `_STATE`, and the abort clears the stored size error. The bridge treats `_STATE` as recoverable and rebuilds and replays until the progress deadline ([#45](https://github.com/Ronitsabhaya75/Kafka-FDB-Streamline/issues/45)).

**Rebuild** when the failure left state only a resume from checkpoint clears: producer `closed` or `fatal`, listener `delivery_failed` (`SerializationError`), or listener `awaiting_ack` after a non-fatal transactional abort (no `commit_outstanding`). A rebuild stays inside the tenure and never claims. It does nothing while `commit_outstanding` is set (rule 7), closes the old producer and listener, loads the checkpoint under the tenure's lease, re-runs the stream checks, starts a new `FDBMutationListener` from that cursor and builds a producer from `producer_factory`. A failed rebuild closes whatever it built and backs off; the gate runs again before the new pipeline's first step.

### Self-drop gate, release and teardown

Every consume (including each first-consume 2000 retry inside the listener, via `before_consume`), produce, flush, commit, save and ack is gated: once `tenure.lost` is set or the self-drop deadline passes, the call is never made and the tenure drops (no Kafka commit, `producer.close(timeout=0)`, no ack, no release). Release (SIGTERM or runtime failure) stops polling, finishes the outstanding reply through save, closes the producer, then the listener, then releases the lease, all under the shutdown deadline; an overrun or `lost` switches to drop. Every wait and deadline goes through the injected `Clock`. Details: [taking and giving up a stream](FAILOVER-SPEC.md#taking-and-giving-up-a-stream).

---

## Guarantees and limitations

| Property | Status |
|----------|--------|
| At-least-once (both modes) | Yes |
| No ack before Kafka delivery and a successful checkpoint | Yes |
| One partition per step | Yes, via a non-empty stable key |
| Kafka-side atomicity (txn mode) | Yes, for `read_committed` consumers |
| Cross-system exactly-once | No. The CDC cursor is not inside the Kafka transaction. |
| Duplicate suppression | No. Consumers dedup on `(stream, version, sequence)`. |

## FDB checkpoint backend and CLI

`cdc.checkpoint_path` is required: cursors and leases live in the sink-checked FDB
checkpoint store. The pod runs the overlap guard and registration once at pod start;
each tenure checks stream identity, range and the sink-checked checkpoint after its
claim, and every save, load and ack is fenced by the tenure's lease. FDB checkpoint writes
use the existing checkpoint callback and preserve phase-only retries.

The `streamline-daemon` command runs one `Pod` per process with signal handling. It
chooses `fdb.cdc.<stream_name>` unless overridden.
See [FDB checkpoint and CLI contract](FDB-CHECKPOINT-SPEC.md) for the wire format,
configuration, exit codes and tests.
Lease-based take/give-up in `Bridge`:
[taking and giving up a stream](FAILOVER-SPEC.md#taking-and-giving-up-a-stream).
