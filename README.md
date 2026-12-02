# Kafka-FDB-Streamline

Streams changes from a FoundationDB directory to a Kafka topic using FDB's native CDC. See [`Proposal.md`](Proposal.md) for scope and design.

## Getting started

```bash
make setup && source .venv/bin/activate
make lint
```

Requires Python 3.12. Commits must be signed — see [Signed commits](docs/conventions.md#signed-commits).

Kafka producer behavior and local verification are documented in the
[`Kafka producer specification`](docs/KAFKA-PRODUCER-SPEC.md).

## Install

```bash
pip install .
```

Installs the `fdb-kafka-bridge` distribution, which provides the import packages `fdb_kafka_bridge` (subpackages `bridge`, `cdc`, `kafka`, `serialization`) and `fdbkafka` (generated Protobuf).

`libfdb_c` is a system requirement that pip does not install. The `foundationdb` Python package depends on it at runtime: `import fdb` succeeds without it, but `fdb.api_version()` raises `Unable to locate the FoundationDB API shared library!`. For the durable bridge, install an API-800 native client containing the patch specified in [native client minimum and build instructions](docs/FDB-CHECKPOINT-SPEC.md#native-client-minimum). The 8.0.0 binary in the [`Dockerfile`](Dockerfile) is a development/CI fixture and does not meet that deployment minimum; matching its version alone is insufficient.

## Run the durable bridge

```bash
streamline-daemon --stream-name orders --subspace-prefix orders: \
  --kafka-bootstrap-servers localhost:9092 --pod-name bridge-0
```

Each process is one pod of an active/passive pool. Run at least two replicas: one leads
the stream under an FDB lease, the others take over within seconds if it dies. The CLI
publishes to `fdb.cdc.orders` and saves a sink-checked FDB cursor before acknowledging
each delivered reply. Moving from a single-replica v1 deployment needs one `Recreate`
rollout; see [deployment](docs/FAILOVER-SPEC.md#deployment-exit-codes-and-alerts).

### Configuration

- `--pod-name` (`STREAMLINE_POD_NAME`, config `pod.name`) names the pod in owner records
  and logs; it defaults to the host name and is display-only.
- FDB checkpoints are mandatory (`cdc.checkpoint_path`; the CLI default path works).
- `cdc.cursor_file` and `kafka.transactional_id` (`--transactional-id`) are config
  errors (exit 2). File cursors are not imported: the first start resumes from the
  stream's `min_version`.
- `--flush-timeout-s` (`pipeline.flush_timeout_seconds`, default 5) bounds each Kafka
  flush and transactional commit attempt; values at or above the 10 s progress deadline
  are a config error (exit 2).

All flags: [CLI](docs/FDB-CHECKPOINT-SPEC.md#cli).

This daemon requires a patched native FDB client
containing [FoundationDB #14351](https://github.com/apple/foundationdb/pull/14351);
the unpatched 8.0.0 client pinned by the development Dockerfile does not qualify.
See [native client minimum](docs/FDB-CHECKPOINT-SPEC.md#native-client-minimum) for the
exact `release-8.0` revision and artifact verification requirements.
Configuration, recovery and live tests:
[`FDB checkpoints and CLI`](docs/FDB-CHECKPOINT-SPEC.md); multi-pod failover:
[`Failover`](docs/FAILOVER-SPEC.md).

## Contributing

Repo layout, branching, code style and PR workflow: [`docs/conventions.md`](docs/conventions.md). Coding-agent guidance: [`AGENTS.md`](AGENTS.md).
