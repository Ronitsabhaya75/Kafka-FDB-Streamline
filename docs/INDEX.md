# Docs index

Map of the project's docs. Check here before reading docs wholesale, then open only what the task needs. Adding or substantially changing a doc means updating its row.

| Doc | Read it for |
|-----|-------------|
| [`../README.md`](../README.md) | Setup, installation, durable bridge / multi-stream supervisor CLIs, patched native-client requirement and source-build route. |
| [`assets/streamline-flow.svg`](assets/streamline-flow.svg) | Animated README architecture diagram (FDB → CDC → supervisor → Kafka). |
| [`../Proposal.md`](../Proposal.md) | Project scope, goals, architecture, sponsor requirements |
| [`conventions.md`](conventions.md) | Repo layout, branching, code style, local setup (incl. Trello MCP), PR rules |
| [PR review skill](../.agents/skills/review-streamline-pr/SKILL.md) | Agent workflow for reviewing a pull request and drafting source-linked feedback. |
| [`CDC-DEEP-DIVE.md`](CDC-DEEP-DIVE.md) | FDB native CDC: stream lifecycle, ack/resume semantics, Python API (#13925), limitations, API version 800 gate, Kafka key/partitioning, #13925/#13971 ABI risk. Its TL;DR table links each section. |
| [`kafka-delivery-guarantees.md`](kafka-delivery-guarantees.md) | Kafka delivery semantics (acks, idempotence), exactly-once transaction strategies, error handling, and Python client (`confluent-kafka` vs `kafka-python`) comparison. |
| [`KAFKA-PRODUCER-SPEC.md`](KAFKA-PRODUCER-SPEC.md) | `fdb_kafka_bridge.kafka.MutationProducer` contract: mandatory durability settings, transactional mode, sticky errors, fatal and closed states, close behaviour (purge and release), flush_or_raise, cluster identity lookup, record-size limits and headroom, and local Kafka verification commands. |
| [`SERIALIZATION-SPEC.md`](SERIALIZATION-SPEC.md) | `src/fdb_kafka_bridge/serialization/` contract: public API, wire mapping, input rules, errors and decode failures, reader contract for a version group |
| [`BRIDGE-PIPELINE-SPEC.md`](BRIDGE-PIPELINE-SPEC.md) | `fdb_kafka_bridge.bridge` contract: `BridgePipeline` single-step coordinator and `Bridge` autonomous daemon (strict configuration incl. `transactional_id` and record-size validation, producer wiring, durable stream-checked cursor persistence, recovery and rebuild retry, one total shutdown deadline, shutdown-safe rebuild/run entry, permanent `MSG_SIZE_TOO_LARGE`, caller checklist incl. the `commit_outstanding` rule), FDB checkpoint backend and production CLI. |
| [`SUPERVISOR-SPEC.md`](SUPERVISOR-SPEC.md) | Multi-stream supervisor contract: StreamSpec, resolver hook, registry, isolated permanent failures, health snapshot, bounded global shutdown, sizing and ordering limits, `streamline-supervisor` CLI. |
| [`superpowers/specs/2026-12-01-multi-stream-supervisor-design.md`](superpowers/specs/2026-12-01-multi-stream-supervisor-design.md) | Design for concurrent multi-stream supervisor & worker registry: one `Bridge` per stream, resolver stub, isolated permanent failures, overlap rejection, bounded global shutdown. |
| [`superpowers/plans/2026-12-01-multi-stream-supervisor.md`](superpowers/plans/2026-12-01-multi-stream-supervisor.md) | Implementation plan for the multi-stream supervisor (TDD task breakdown). |
| [`CDC-CONSUMER-SPEC.md`](CDC-CONSUMER-SPEC.md) | `src/fdb_kafka_bridge/cdc/` contract: FDBClient, stream lifecycle, bounded record polling with derived per-stream record caps, opt-in idle-reply ack coalescing, unordered-stream precondition, corrected client/listener API, retention-checked resume, bounded acknowledgement with cancellation completion and preserved shutdown errors, consume cancellation, durable checkpoint exports |
| [`../demo/README.md`](../demo/README.md) | Live 10,000-mutation bridge demo: prerequisites, Docker Compose setup, CLI flags. |
| [`FDB-CHECKPOINT-SPEC.md`](FDB-CHECKPOINT-SPEC.md) | Stable subspace checkpoints, owner-epoch fencing, retention guards, transient transaction timeouts, ack cancellation completion, worker-error precedence, clean signalled resume cancellation, patched native-client build instructions, failed-starter eviction and unordered-stream limitations, card/backend scope, executable offline reset runbook, CLI and live verification. |
| [`../benchmarks/0.1.0v/README.md`](../benchmarks/0.1.0v/README.md) | v0.1.0 end-to-end benchmarks: 10-min sustained run (9.45M muts core loop, -0.049 backlog slope), 58,417 mut/s unthrottled throughput, and 6,537 atomic checkpoints. |
