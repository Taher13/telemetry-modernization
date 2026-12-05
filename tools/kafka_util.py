"""Small Kafka helpers shared by the loader and the evidence harnesses."""
from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

ROOT = Path(__file__).resolve().parents[1]
RAW_TOPIC = "vehicle.telemetry.raw"
RECORDED = ROOT / "data" / "recorded" / "vehicle.telemetry.raw.jsonl"
MANIFEST = ROOT / "data" / "recorded" / "manifest.json"
PARTITIONS = 3


def bootstrap() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")


def admin() -> AdminClient:
    return AdminClient({"bootstrap.servers": bootstrap()})


def wait_for_broker(timeout_s: float = 90) -> None:
    deadline = time.time() + timeout_s
    last = None
    while time.time() < deadline:
        try:
            admin().list_topics(timeout=3)
            return
        except KafkaException as e:  # broker still starting
            last = e
            time.sleep(1)
    raise RuntimeError(f"broker at {bootstrap()} not reachable: {last}")


def fresh_broker() -> str:
    """Give the harness an empty broker.

    BROKER_MODE=compose (default): recreate the docker compose Redpanda container.
    BROKER_MODE=external (CI service container): delete every topic and consumer
    group on the broker at KAFKA_BOOTSTRAP instead.
    """
    mode = os.environ.get("BROKER_MODE", "compose")
    if mode == "compose":
        subprocess.run(["docker", "compose", "down", "-v", "--remove-orphans"], cwd=ROOT, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.run(["docker", "compose", "up", "-d", "--wait"], cwd=ROOT, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    wait_for_broker()
    if mode != "compose":
        a = admin()
        topics = [t for t in a.list_topics(timeout=10).topics if not t.startswith("_")]
        if topics:
            for f in a.delete_topics(topics, operation_timeout=30).values():
                f.result()
        groups = [g.group_id for g in a.list_consumer_groups().result().valid]
        if groups:
            for f in a.delete_consumer_groups(groups).values():
                f.result()
        time.sleep(2)
    return mode


def create_topics(names: list[str], partitions: int = PARTITIONS) -> None:
    a = admin()
    existing = a.list_topics(timeout=10).topics
    new = [NewTopic(n, num_partitions=partitions, replication_factor=1) for n in names if n not in existing]
    if new:
        for f in a.create_topics(new, operation_timeout=30).values():
            f.result()


def load_recorded(path: Path = RECORDED, topic: str = RAW_TOPIC) -> int:
    """Produce the recorded topic in file order, key = VIN (Java-compatible murmur2 partitioning)."""
    import json

    create_topics([topic])
    p = Producer({"bootstrap.servers": bootstrap(), "partitioner": "murmur2_random", "linger.ms": 20,
                  "enable.idempotence": True, "compression.type": "lz4"})
    n = 0
    with path.open() as fh:
        for line in fh:
            line = line.rstrip("\n")
            if not line:
                continue
            key = json.loads(line)["vin"]
            while True:
                try:
                    p.produce(topic, key=key.encode(), value=line.encode())
                    break
                except BufferError:
                    p.poll(0.1)
            n += 1
            if n % 5000 == 0:
                p.poll(0)
    if p.flush(60) != 0:
        raise RuntimeError("loader could not flush all records")
    return n


def end_offsets(topic: str) -> dict[int, int]:
    c = Consumer({"bootstrap.servers": bootstrap(), "group.id": "offset-probe", "enable.auto.commit": False,
                  "isolation.level": "read_committed"})
    try:
        md = c.list_topics(topic, timeout=10).topics[topic]
        return {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in md.partitions}
    finally:
        c.close()


def read_topic(topic: str, isolation: str = "read_committed", idle_s: float = 3.0) -> list[dict]:
    """Read a whole topic from the beginning. Returns dicts with partition, offset, key, value (str)."""
    c = Consumer({"bootstrap.servers": bootstrap(), "group.id": f"reader-{topic}-{time.time_ns()}",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest", "isolation.level": isolation})
    md = c.list_topics(topic, timeout=10).topics.get(topic)
    if md is None or md.error is not None:
        c.close()
        return []
    tps = [TopicPartition(topic, p, 0) for p in md.partitions]
    # With read_committed the high watermark is the last stable offset.
    ends = {tp.partition: c.get_watermark_offsets(tp, timeout=10)[1] for tp in tps}
    c.assign(tps)
    out: list[dict] = []
    done = {p for p, end in ends.items() if end == 0}
    last_progress = time.time()
    while len(done) < len(ends) and time.time() - last_progress < idle_s + 30:
        msgs = c.consume(1000, timeout=0.5)
        if not msgs:
            # Positions can sit just past the end because of transaction markers.
            for p, end in ends.items():
                pos = c.position([TopicPartition(topic, p)])[0].offset
                if pos >= end:
                    done.add(p)
            continue
        last_progress = time.time()
        for m in msgs:
            if m.error():
                raise KafkaException(m.error())
            out.append({"partition": m.partition(), "offset": m.offset(),
                        "key": m.key().decode() if m.key() is not None else None,
                        "value": m.value().decode() if m.value() is not None else None})
            if m.offset() + 1 >= ends[m.partition()]:
                done.add(m.partition())
    c.close()
    return out
