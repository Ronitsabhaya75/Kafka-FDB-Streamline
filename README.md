# Kafka-FDB-Streamline

<p align="center">
  <strong>Native FoundationDB CDC → Kafka</strong><br/>
  Durable, ordered change streams with a concurrent multi-stream supervisor.
</p>

<p align="center">
  <a href="https://github.com/Ronitsabhaya75/Kafka-FDB-Streamline/actions"><img alt="CI" src="https://img.shields.io/github/actions/workflow/status/Ronitsabhaya75/Kafka-FDB-Streamline/ci.yml?branch=main&label=CI&style=flat-square"></a>
  <img alt="Python" src="https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white">
  <img alt="FoundationDB" src="https://img.shields.io/badge/FoundationDB-CDC-14b8a6?style=flat-square">
  <img alt="Kafka" src="https://img.shields.io/badge/Kafka-producer-38bdf8?style=flat-square&logo=apachekafka&logoColor=white">
</p>

<p align="center">
  <img src="docs/assets/streamline-flow.svg" alt="Animated flow: FoundationDB to native CDC to Stream Supervisor to Kafka" width="920"/>
</p>

Streams committed FoundationDB mutations through native CDC into Kafka topics. Scope and sponsor design live in [`Proposal.md`](Proposal.md). Doc map: [`docs/INDEX.md`](docs/INDEX.md).

## How it works

Each stream keeps the strict stop-and-wait path:

```text
consume one CDC reply → serialize → confirm Kafka → checkpoint → ack FDB
```

Throughput scales by running **independent streams concurrently** inside one process — not by overlapping unacknowledged replies on the same stream.

```mermaid
flowchart LR
  FDB[FoundationDB] --> CDC[Native CDC streams]
  CDC --> SUP[Stream Supervisor]
  SUP --> WA[Bridge worker A]
  SUP --> WB[Bridge worker B]
  SUP --> WC[Bridge worker C]
  WA --> KA[Kafka topic A]
  WB --> KB[Kafka topic B]
  WC --> KC[Kafka topic C]
```

| Mode | Entry point | Use when |
|------|-------------|----------|
| Single stream | `streamline-daemon` | One CDC stream / one replica |
| Multi-stream | `streamline-supervisor` | Several explicit streams in one process |

Contract details: [`docs/SUPERVISOR-SPEC.md`](docs/SUPERVISOR-SPEC.md) · [`docs/BRIDGE-PIPELINE-SPEC.md`](docs/BRIDGE-PIPELINE-SPEC.md)

## Getting started

```bash
make setup && source .venv/bin/activate
make lint
make test
```

Requires **Python 3.12**. Commits must be signed — see [Signed commits](docs/conventions.md#signed-commits).

## Install

```bash
pip install .
```

Installs the `fdb-kafka-bridge` distribution (`fdb_kafka_bridge` + generated `fdbkafka` Protobuf package).

`libfdb_c` is a system dependency pip does not install. `import fdb` can succeed while `fdb.api_version()` fails with `Unable to locate the FoundationDB API shared library!`. For the durable bridge, install an **API-800** native client with the patch in [native client minimum](docs/FDB-CHECKPOINT-SPEC.md#native-client-minimum). The 8.0.0 binary in the [`Dockerfile`](Dockerfile) is a CI fixture and is **not** that deployment minimum.

## Run

### Single-stream daemon

```bash
streamline-daemon --stream-name orders --subspace-prefix orders: \
  --kafka-bootstrap-servers localhost:9092
```

Publishes to `fdb.cdc.orders` and persists a sink-checked FDB cursor before each ack. Run **one replica per stream** (`replicas: 1`, Kubernetes `strategy: Recreate`). Overlapping replicas fence each other but cannot retract in-flight Kafka records.

Requires a patched native client with [FoundationDB #14351](https://github.com/apple/foundationdb/pull/14351). See [native client minimum](docs/FDB-CHECKPOINT-SPEC.md#native-client-minimum).

### Multi-stream supervisor

```bash
streamline-supervisor --config supervisor.json
```

Example `supervisor.json`:

```json
{
  "fdb": {"api_version": 800, "cluster_file": null},
  "kafka_bootstrap_servers": "localhost:9092",
  "shutdown_timeout_seconds": 20,
  "streams": [
    {
      "source_id": "app",
      "stream_name": "orders",
      "begin_key": "6f72646572733a",
      "end_key": "6f72646572733b",
      "topic": "fdb.cdc.orders",
      "checkpoint_path": ["fdb-kafka-bridge", "checkpoints", "orders"]
    },
    {
      "source_id": "app",
      "stream_name": "payments",
      "begin_key": "7061796d656e74733a",
      "end_key": "7061796d656e74733b",
      "topic": "fdb.cdc.payments",
      "checkpoint_path": ["fdb-kafka-bridge", "checkpoints", "payments"]
    }
  ]
}
```

Duplicate stream identities, overlapping ranges, and shared `cursor_file` paths are rejected. A permanent failure on one worker marks it unhealthy; siblings keep running. SIGINT/SIGTERM stops every worker under one global deadline.

## Docs

| Doc | For |
|-----|-----|
| [`docs/SUPERVISOR-SPEC.md`](docs/SUPERVISOR-SPEC.md) | Multi-stream supervisor contract |
| [`docs/FDB-CHECKPOINT-SPEC.md`](docs/FDB-CHECKPOINT-SPEC.md) | Checkpoints, CLI, recovery |
| [`docs/KAFKA-PRODUCER-SPEC.md`](docs/KAFKA-PRODUCER-SPEC.md) | Producer durability & verification |
| [`docs/CDC-CONSUMER-SPEC.md`](docs/CDC-CONSUMER-SPEC.md) | CDC listener / ack semantics |
| [`docs/conventions.md`](docs/conventions.md) | Branching, style, PRs |
| [`AGENTS.md`](AGENTS.md) | Coding-agent guidance |

## Contributing

Repo layout, branching, and PR workflow: [`docs/conventions.md`](docs/conventions.md).
