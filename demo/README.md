# Live FoundationDB CDC → Kafka bridge demo

`run_demo.py` is the live FoundationDB CDC to Kafka demonstration. It does not
use a browser or a simulator.

## Modes

### Batch (default)

Write a fixed mutation count, then wait for the bridge to drain and verify
exact-once content against the committed workload:

1. Connect to FoundationDB with API version 800.
2. Configure and start the autonomous Kafka bridge daemon.
3. Commit representative FDB writes and atomic mutations.
4. Stream CDC mutations through Protobuf into Kafka with durable acknowledgements.
5. Consume the records from Kafka.
6. Verify every mutation byte for byte against the committed workload, plus
   VersionEnd boundaries, sequence numbers and declared totals.
7. Drain and stop the bridge cleanly, then report final metrics.

### Sustained

Keep writing while the bridge and a Kafka consumer run concurrently, then assert
catch-up and at-least-once delivery (duplicates reported, not treated as loss):

1. Seed clear-range targets, then start the bridge daemon and a background
   Kafka collector. Seeds are committed before CDC registration so those
   `SET_VALUE`s never enter Kafka.
2. Run a background writer thread for `--duration` at `--target-rate`
   (optional `--count` cap). The main thread monitors backlog, cursor lag,
   and catch-up.
3. Sample two different lags:
   - **mutation backlog** (`written - published`), soft-warned once above
     `--max-backlog`;
   - **cursor-version lag** (`writer last committed version - bridge
     last_consumed_version`), reported as current and maximum.
4. After writers stop, wait until mutation backlog is zero within
   `--catchup-timeout`.
5. Keep consuming until every written index is present and every version has
   a VersionEnd whose total matches its sequence numbers. A raw mutation count
   is not enough: duplicates can reach that count early, and the last mutation
   can arrive before its VersionEnd. Identical `(fdb_version, sequence_no)`
   replays pass; conflicting contents at that coordinate fail.
6. Print written / published / acks / backlog / cursor lag / commit-to-ack
   latency / catch-up / e2e timings.

**Lag threshold:** default `--max-backlog` is `max(target_rate * 5, 1000)` mutations
(about five seconds of target throughput). Exceeding it prints a one-time warning;
the hard gate is catch-up after writers stop.

**Cursor lag** is FoundationDB versions, the same difference the v0.1.0 benchmark
samples. The summary also prints that maximum divided by 1,000,000 as an
approximate duration.

**Kafka ack latency** is commit-start to the cursor checkpoint. The bridge writes
that checkpoint only after the Kafka flush or transactional commit succeeds.
Samples are polled, so each one can be late by up to one poll interval.
Monitor sample intervals in the summary are progress-tick gaps, not this latency.

## Prerequisites

Running the demonstration requires live FoundationDB 8.0 (with CDC enabled)
and Kafka broker services, normally supplied by the project's Docker Compose stack.

## Batch command

```bash
docker compose -f .devcontainer/docker-compose.yml up -d --build
docker compose -f .devcontainer/docker-compose.yml exec app \
  pip3 install --break-system-packages -r requirements-dev.txt
docker compose -f .devcontainer/docker-compose.yml exec app \
  env PYTHONPATH=.:src:protobuf/gen python3 demo/run_demo.py --count 10000
```

Use `--kafka-bootstrap-servers` and `--timeout` to override the broker address
or the default one-hour deadline.

## Sustained command (card #54 reproduce)

```bash
docker compose -f .devcontainer/docker-compose.yml exec app \
  env PYTHONPATH=.:src:protobuf/gen python3 demo/run_demo.py \
  --mode sustained --duration 30 --target-rate 500 --seed 1 \
  --catchup-timeout 60
```

Optional flags: `--count N` (hard write cap), `--max-backlog N` (soft lag threshold).

## Live integration test

```bash
docker compose -f .devcontainer/docker-compose.yml exec app \
  env FDB_CDC_INTEGRATION=1 KAFKA_INTEGRATION=1 PYTHONPATH=.:src:protobuf/gen \
  pytest tests/demo/test_sustained_integration.py -m integration -v
```
