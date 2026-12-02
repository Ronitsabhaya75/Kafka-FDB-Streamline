"""FDB checkpoint backend configuration."""

import pytest

from fdb_kafka_bridge.bridge.config import from_dict


@pytest.mark.parametrize(
    "cdc",
    [
        {"checkpoint_path": []},
        {"checkpoint_path": "bad"},
        {"checkpoint_path": [""]},
        {"checkpoint_timeout_seconds": float("nan")},
        {"checkpoint_timeout_seconds": True},
        {"checkpoint_retry_limit": True},
        {"checkpoint_retry_limit": -1},
    ],
)
def test_invalid_backend_configuration(cdc: dict[str, object]) -> None:
    with pytest.raises(ValueError):
        from_dict({"cdc": {"stream_name": "s", "checkpoint_path": ["c"], **cdc}})
