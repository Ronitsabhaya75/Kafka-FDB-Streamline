# CDC Consumer Module Spec

Contract for `src/fdb_kafka_bridge/cdc/`: FoundationDB native CDC client initialization, stream
lifecycle, bounded record polling, and safe acknowledgement.

Trello: [Basic FDB Client & Mutation Stream Listener](https://trello.com/c/0Wn8zbEk) (CDC Engine).
Related architecture: [`CDC-DEEP-DIVE.md`](CDC-DEEP-DIVE.md).
Schema: [`mutations.proto`](../protobuf/proto/fdbkafka/cdc/v1/mutations.proto).

## 1. Scope & Rules

- **FoundationDB API version:** Strictly gated on API version 800 (`fdb.api_version(800)`).
  Selecting an API version < 800 raises `CDCNotSupportedError`.
- **Stream mode:** Only unordered native CDC streams are supported. Ordered streams,
  including single-partition ordered streams, are unsupported: cancelling an ordered
  acknowledgement can reset the native position backwards before retry succeeds.
  `CdcStreamInfo` does not expose ordered mode, so the bridge cannot reliably reject it
  at startup. An ordered stream's replay may then trigger a checkpoint regression.
  Mode detection and post-ack position validation are follow-up work.
- **Subspace range alignment:** Stream registration covers `[rawPrefix, strinc(rawPrefix))`,
  ensuring bare prefix and escaped suffix keys are strictly included
  ([CDC deep dive §2.5](CDC-DEEP-DIVE.md#25-registering-a-directorys-range-)).
- **Ordering & Lifecycle:**
  `consume()` → durably process/checkpoint → `acknowledge()`.
  Acknowledgement is cumulative, takes no arguments, and advances the cluster retention
  watermark to `last_consumed_version + 1`. A listener rejects another consume until a
  non-empty `poll_records()` result is acknowledged. There is no automatic acknowledgement:
  the listener cannot know whether Kafka publication and checkpoint persistence have
  completed. A serialization failure permanently blocks acknowledgement on that listener;
  close it and resume from the last durable cursor.
- **Protobuf Fidelity:** Raw FDB mutations are mapped directly into Protobuf types
  (`FDBSingleKeyMutation`, `FDBClearRange`, `FDBMutation`, `FDBMutationBatch`, `FDBMutationRecord`).
  `poll_records()` uses `fdb_kafka_bridge.serialization.serialize_version_group()` to split each
  version group into records no larger than `max_record_bytes`, then emits its
  `VersionEnd`. A reply watermark beyond the final version group is represented by an
  additional zero-mutation `VersionEnd`, unless idle coalescing withholds it (below).
  Every returned record must be durably processed before ack.
- **Idle acknowledgement cadence:** an idle reply carries no version groups, only an
  advanced watermark. By default each one returns a single zero-mutation `VersionEnd` that
  must be acked before the next poll (one ack per idle reply; idle replies arrive almost
  immediately, ~0.5 ms apart observed on a single-node cluster). Setting
  `idle_ack_max_replies` (N) and/or `idle_ack_max_seconds` (T) enables cumulative-ack
  coalescing ([CDC deep dive §1.3](CDC-DEEP-DIVE.md#13-acknowledgement-semantics-),
  [§2.7](CDC-DEEP-DIVE.md#27-threads-blocking-and-the-network-thread-)): an idle reply
  below threshold returns `[]` and needs no ack. Once N idle replies (this one included)
  accumulate since the last ack, or T seconds pass since the last ack (or start/resume),
  the reply flushes as one `VersionEnd` at the latest watermark, acked as usual; with both
  set, whichever is reached first flushes. T is soft: it is checked only when a reply
  arrives, since `consume()` long-polls, so a T at or below the native idle reply cadence
  flushes every idle reply; set it well above. Data replies are unchanged and their ack
  subsumes skipped idle progress; ack and start/resume reset both bounds. Skipped progress
  un-acked at close is re-consumed as an idle reply after resume. Downstream sees
  `VersionEnd` heartbeats less often. After a `[]`, `get_position()` is past the last ack:
  checkpoint a position only for a reply you then acknowledge, never after a `[]`.
  Coalescing is a listener option only; the Bridge daemon does not expose it.
- **Resume Safety:** Resume waits until a fresh database read version reaches the cursor's
  `last_consumed_version`, then re-acknowledges the resumed cursor before polling. This
  restores the native consumer's retention watermark after process restart.

## 2. Public API

Import from `fdb_kafka_bridge.cdc`; everything in its `__all__` is contract.

### 2.1 Client & Connection (`src/fdb_kafka_bridge/cdc/client.py`)

```python
init_fdb(api_version: int = 800) -> None
```
Initializes the FDB C-bindings API version idempotently. Raises `CDCNotSupportedError`
if `fdb` is not installed or `api_version < 800`.

```python
class FDBClient:
    def __init__(self, cluster_file: str | None = None, api_version: int = 800) -> None: ...
    def open(self) -> Any: ...
    def close(self) -> None: ...
    def register_cdc_stream(self, name: bytes | str, begin_key: bytes, end_key: bytes) -> int: ...
    def create_cdc_consumer(self, name: bytes | str) -> Any: ...
    def resume_cdc_consumer(self, cursor: Any) -> Any: ...
    def validate_resume_cursor(self, name: bytes | str, cursor: Any) -> None: ...
    def remove_cdc_stream(self, name: bytes | str) -> None: ...
    def list_cdc_streams(self) -> list[Any]: ...
    def get_read_version(self) -> int: ...
```

### 2.2 Mutation Stream Listener (`src/fdb_kafka_bridge/cdc/listener.py`)

```python
class FDBMutationListener:
    def __init__(
        self,
        client: FDBClient,
        stream_name: str | bytes,
        *,
        key_range: tuple[bytes, bytes] | None = None,
        subspace: Any | None = None,
        cursor: Any | None = None,
        max_record_bytes: int | None = None,
        resume_timeout_seconds: float = 10.0,
        resume_poll_interval_seconds: float = 0.05,
        ack_timeout_seconds: float = 5.0,
        proxy_consume_poll_timeout_seconds: float = 5.0,
        before_ack: Callable[[], None] | None = None,
        before_consume: Callable[[], None] | None = None,
        idle_ack_max_replies: int | None = None,
        idle_ack_max_seconds: float | None = None,
    ) -> None: ...

    def start(self) -> None: ...
    def close(self) -> None: ...
    def cancel_pending(self) -> None: ...
    def poll_records(self, bridge_timestamp_ns: int | None = None) -> list[mutations_pb2.FDBMutationRecord]: ...
    def acknowledge(self) -> None: ...
    def get_position(self) -> Any: ...
```

Supply exactly one of `key_range` or `subspace` to register a stream when the listener
starts. Omit both to consume a stream registered elsewhere. Supplying both is invalid.
The listener's `before_ack` callback runs before restoring a resumed acknowledgement.
`before_consume` runs before every native consume attempt, including each first-consume
2000 retry; whatever it raises ends the poll and stops the retries. The `Bridge` passes its
self-drop gate here, so a leader frozen inside the retry loop cannot consume after a
takeover.
The independent `BridgePipeline.before_ack` hook runs before every normal ack attempt,
including retries.
Leave both `idle_ack_*` bounds `None` for per-reply idle acks; set either to coalesce
idle replies (§1). N must be an `int` >= 1 and T a finite `int` or `float` > 0 (`bool`
rejected); wrong types raise `TypeError`, bad values `ValueError`.

`max_record_bytes` bounds each record **value** only. `None` (the default) derives it from
the stream name's UTF-8 bytes, which the bridge uses as the Kafka key:
`max_record_bytes_for_key(key)` = librdkafka's default `message.max.bytes` (1,000,000)
minus the key minus the 36-byte per-message overhead, so a full-size record fits the
producer's limit. The helper lives in `fdb_kafka_bridge.record_size` (re-exported by
`fdb_kafka_bridge.kafka`), so the CDC layer never imports the Kafka client. A caller that
produces under a different key (e.g. `BridgePipeline(partition_key=...)`) must pass
`max_record_bytes=max_record_bytes_for_key(key)` itself.

The stream name also sits in every record's envelope, so it counts twice. Whether derived
or explicit, the budget must hold the stream's largest possible `VersionEnd`
(`min_record_cap(stream_name)`: the name plus about 50 bytes); otherwise every watermark
would fail identically on each replay, so the constructor raises `ValueError`. With the
derived default this caps the stream name at roughly 500 KB. An explicit value is
otherwise used as given; the caller owns the full budget, see
[Record size](KAFKA-PRODUCER-SPEC.md#record-size).

### 2.3 Prefix Utilities (`src/fdb_kafka_bridge/cdc/listener.py`)

- `strinc(key: bytes) -> bytes`: Computes the lexicographically adjacent prefix upper bound.
- `subspace_to_key_range(subspace: Any) -> tuple[bytes, bytes]`: Extracts `(prefix, strinc(prefix))`.

### 2.4 Errors (`src/fdb_kafka_bridge/cdc/errors.py`)

- `CDCError`: Base class for CDC exceptions.
- `CDCNotSupportedError`: FDB bindings missing, API version < 800, or native CDC
  unavailable in the loaded binding.
- `CDCConsumerClosedError`: Operation attempted on closed consumer handle.
- `CDCInvalidCursorError`: Invalid resume cursor coordinates.
- `CDCInvalidRangeError`: Invalid key range supplied.
- `CDCConsumeError`: Base for a failed native `consume`/`acknowledge`. Carries the
  native FoundationDB `code` on the surface, not behind `__cause__`.
  - `CDCRetryableError`: `server_overloaded` (1211) or an acknowledgement timeout. Retry with bounded backoff;
    if it repeats at one commit version it is the L1 poison pill — escalate, do
    not spin.
  - `CDCTerminalError`: `transaction_too_old` (1007) or `client_invalid_operation`
    (2000). 1007 requires operator recovery. The listener retries 2000 only on the
    first consume of each new handle (fresh or resume), within
    `proxy_consume_poll_timeout_seconds`, then
    raises it as terminal. Match that setting to the server's consume poll timeout
    (`CDC_PROXY_CONSUME_POLL_TIMEOUT`, default 5.0 s, set via
    `--knob_cdc_proxy_consume_poll_timeout` or `foundationdb.conf`; needs a restart).
    The predecessor's proxy hold normally ends within ms; cancelling it client-side does
    not release it ([deep dive §2.7](CDC-DEEP-DIVE.md#27-threads-blocking-and-the-network-thread-)).

Only these three CDC error codes are classified ([CDC deep dive §3](CDC-DEEP-DIVE.md#errors-we-have-to-map-),
whose standard `is_retryable` predicate is wrong about two of them). Any other native
`FDBError` propagates unwrapped so callers keep normal FDB retry and diagnostics. A
non-native consume/ack failure is wrapped as `CDCError` with the original as its cause.

## 3. Testing

Unit tests run without FoundationDB. The live-cluster integration test is skipped unless
`FDB_CDC_INTEGRATION=1` is set in an environment containing the API-800 Python bindings,
CDC-enabled client library, and a reachable CDC-enabled cluster.

## Durable FDB checkpoints

`fdb_kafka_bridge.cdc` exports `CheckpointStore`, `CheckpointCursor`, `SinkIdentity`
and the checkpoint error classes. The store validates Kafka destination identity
and cursor monotonicity before advancing. See [FDB checkpoints](FDB-CHECKPOINT-SPEC.md)
for the storage layout, overlap guards and bridge integration.


Resume checks the current stream registration and requires `cursor + 1 >= min_version`
before restoring an ack. A stale cursor raises `CDCInvalidCursorError`. Both restored
and normal ack futures use `ack_timeout_seconds`; expiry explicitly cancels the future
and waits for cancellation completion before returning a retryable timeout. Only native
1101 (`operation_cancelled`) is suppressed; a racing success still permits safe ack
retry, while other native errors keep their original classification. The delivered
reply remains pending for retry. Waiting for cancellation can exceed the ack timeout;
the daemon's separate total shutdown deadline still bounds process teardown.
`cancel_pending()` prevents new operations and cancels a parked consume. Restored and
normal acknowledgement paths preserve `CDCConsumerClosedError` when shutdown prevents
an operation, rather than wrapping it as a generic `CDCError`. `close()` cancels any
pending future before releasing the handle; closing the native handle alone does not
cancel a consume.

Native-client deployment requirements, including the `release-8.0` future-lifetime
fix required for off-network-thread cancellation/release, are in
[FDB checkpoint specification](FDB-CHECKPOINT-SPEC.md#native-client-minimum).
