"""FoundationDB CDC → Kafka bridge pipeline.

Public contract: one CDC reply at a time, serialised to Protobuf, published
to Kafka, checkpointed, then acknowledged back to FDB. Both modes provide
at-least-once delivery; neither provides cross-system exactly-once.
"""

from fdb_kafka_bridge.bridge.config import (
    BridgeConfig,
    CDCConfig,
    FDBConfig,
    KafkaConfig,
    PipelineConfig,
    from_dict,
)
from fdb_kafka_bridge.bridge.pipeline import (
    Bridge,
    BridgeMetrics,
    BridgePipeline,
    Checkpoint,
)
from fdb_kafka_bridge.bridge.resolver import StaticConfigResolver, StreamResolver
from fdb_kafka_bridge.bridge.stream_spec import StreamSpec
from fdb_kafka_bridge.bridge.supervisor import (
    StreamSupervisor,
    SupervisorHealth,
    WorkerHealth,
    WorkerState,
)
from fdb_kafka_bridge.bridge.supervisor_config import (
    SupervisorConfig,
    bridge_config_for_spec,
    supervisor_from_dict,
)

__all__ = [
    "Bridge",
    "BridgeConfig",
    "BridgeMetrics",
    "BridgePipeline",
    "CDCConfig",
    "Checkpoint",
    "FDBConfig",
    "KafkaConfig",
    "PipelineConfig",
    "StaticConfigResolver",
    "StreamResolver",
    "StreamSpec",
    "StreamSupervisor",
    "SupervisorConfig",
    "SupervisorHealth",
    "WorkerHealth",
    "WorkerState",
    "bridge_config_for_spec",
    "from_dict",
    "supervisor_from_dict",
]
