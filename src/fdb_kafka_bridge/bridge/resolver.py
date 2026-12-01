"""Stream specification resolution for static config and future Directory Layer sources."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

from fdb_kafka_bridge.bridge.stream_spec import StreamSpec, validate_stream_specs


class StreamResolver(Protocol):
    """Resolve the set of stream specifications for a multi-stream bridge run."""

    def resolve(self) -> Sequence[StreamSpec]:
        """Return validated stream specifications."""
        ...


class StaticConfigResolver:
    """Resolve streams from an explicit in-memory configuration sequence."""

    def __init__(self, specs: Sequence[StreamSpec]) -> None:
        """Store the configured stream specifications."""
        self._specs = specs

    def resolve(self) -> tuple[StreamSpec, ...]:
        """Validate and return a tuple copy of the configured specifications.

        Raises:
            ValueError: If validation fails via :func:`validate_stream_specs`.
        """
        validate_stream_specs(self._specs)
        return tuple(self._specs)