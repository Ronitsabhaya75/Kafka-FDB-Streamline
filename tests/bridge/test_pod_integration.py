"""In-process Pod smoke test on the system clock against live FDB and Kafka."""

import os
import threading
import time
import uuid

import pytest

from fdb_kafka_bridge.bridge.config import from_dict
from fdb_kafka_bridge.bridge.pod import Pod, pod_start
from fdb_kafka_bridge.cdc.client import FDBClient
from fdb_kafka_bridge.cdc.lease import SystemClock, decode_owner
from fdb_kafka_bridge.cdc.listener import strinc
from tests.checkpoints import peek_cursor

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.environ.get("FDB_CDC_INTEGRATION") != "1"
        or os.environ.get("KAFKA_INTEGRATION") != "1",
        reason="requires live FDB and Kafka",
    ),
]

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def test_pod_claims_a_stream_and_releases_on_shutdown() -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    name = f"pod-smoke-{uuid.uuid4().hex[:12]}"
    prefix = name.encode() + b":"
    topic = f"fdb.cdc.{name}"
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])[
        topic
    ].result(30)
    config = from_dict(
        {
            "cdc": {
                "stream_name": name,
                "begin_key": prefix.hex(),
                "end_key": strinc(prefix).hex(),
                "checkpoint_path": ["bridge-tests", name],
            },
            "kafka": {"bootstrap_servers": BOOTSTRAP, "topic": topic},
            "pipeline": {"shutdown_timeout_seconds": 10.0},
            "pod": {"name": "smoke"},
        }
    )
    clock = SystemClock()
    handles = pod_start(config, clock=clock, stop=threading.Event())
    assert handles is not None
    store, stream = handles.store, name.encode()
    pod = Pod(config, handles, clock=clock)
    codes: list[int] = []
    runner = threading.Thread(target=lambda: codes.append(pod.run()), daemon=True)
    client = FDBClient()
    client.open()
    try:
        runner.start()
        tr = client.db.create_transaction()
        tr[prefix + b"k"] = b"v"
        tr.commit().wait()
        version = tr.get_committed_version()
        deadline = time.monotonic() + 30
        while (cursor := peek_cursor(store, stream)) is None or (
            cursor.last_consumed_version < version
        ):
            assert not codes, f"pod exited with {codes}"
            assert time.monotonic() < deadline, "checkpoint never advanced"
            time.sleep(0.1)
        owner_key = store.subspace.pack((stream, "owner"))
        held = decode_owner(store.run_transaction(lambda t: t.get(owner_key).value))
        assert held is not None and held.owner_id is not None
        pod.request_stop()
        runner.join(20)
        assert codes == [0]
        released = decode_owner(store.run_transaction(lambda t: t.get(owner_key).value))
        assert released is not None
        assert (released.epoch, released.owner_id) == (held.epoch, None)
    finally:
        if runner.is_alive():
            pod.request_stop()
            runner.join(20)
        client.remove_cdc_stream(name)
        del client.db[prefix : strinc(prefix)]
        begin, end = store.key_range()
        del client.db[begin:end]
        client.close()
        admin.delete_topics([topic])[topic].result(30)
