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

`libfdb_c` is a system requirement that pip does not install. The `foundationdb` Python package depends on it at runtime: `import fdb` succeeds without it, but `fdb.api_version()` raises `Unable to locate the FoundationDB API shared library!`. For the durable bridge, install an API-800 native client (`8.0.1` or later `8.0.x` pre-release, or a patched build) containing the fix specified in [native client minimum and build instructions](docs/FDB-CHECKPOINT-SPEC.md#native-client-minimum). The [`Dockerfile`](Dockerfile) pins `8.0.1` as a development/CI fixture and is not a production image.

## Run the durable bridge

```bash
streamline-daemon --stream-name orders --subspace-prefix orders: \
  --kafka-bootstrap-servers localhost:9092
```

The CLI publishes to `fdb.cdc.orders` and saves a sink-checked FDB cursor before
acknowledging each delivered reply. Run one replica per stream (`replicas: 1`,
Kubernetes `strategy: Recreate`); overlapping replicas fence each other but cannot
retract in-flight Kafka records.

This daemon requires an API-800 native FDB client
containing [FoundationDB #14351](https://github.com/apple/foundationdb/pull/14351)
(backported in [#14373](https://github.com/apple/foundationdb/pull/14373) and
included in the `8.0.1` pre-release pinned by [`Dockerfile`](Dockerfile);
unpatched `8.0.0` binaries do not qualify).
See [native client minimum](docs/FDB-CHECKPOINT-SPEC.md#native-client-minimum) for the
exact `release-8.0` revision and artifact verification requirements.
Configuration, recovery and live tests:
[`FDB checkpoints and CLI`](docs/FDB-CHECKPOINT-SPEC.md).

## Contributing

Repo layout, branching, code style and PR workflow: [`docs/conventions.md`](docs/conventions.md). Coding-agent guidance: [`AGENTS.md`](AGENTS.md).
