"""Shared helpers for the harness scripts: config, the job registry, Kafka I/O and normalisation."""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import subprocess
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Iterable

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

ROOT = Path(__file__).resolve().parent.parent
RECORDED = ROOT / "data" / "recorded" / "vehicle.telemetry.raw.jsonl"
MANIFEST = ROOT / "data" / "recorded" / "manifest.json"
REPORTS = ROOT / "reports"
RUN_DIR = ROOT / ".run"
SPARK_DIR = ROOT / "telemetry-spark"
RUST_DIR = ROOT / "telemetry-rs"
INPUT_PARTITIONS = 4
SENTINEL_VIN = "ZZZ00000000000000"


def load_env() -> None:
    """Populate os.environ from .env (falling back to .env.example) without overriding real env vars."""
    for name in (".env", ".env.example"):
        path = ROOT / name
        if path.exists():
            for line in path.read_text().splitlines():
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    os.environ.setdefault(k.strip(), v.strip())
            return


def bootstrap() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP", "127.0.0.1:19092")


def input_topic() -> str:
    return os.environ.get("INPUT_TOPIC", "vehicle.telemetry.raw")


def vin_id(vin: str) -> str:
    key = os.environ["VIN_HMAC_KEY"].encode()
    return hmac.new(key, vin.encode(), hashlib.sha256).hexdigest()[:32]


# --------------------------------------------------------------------------- job registry


@dataclass(frozen=True)
class Job:
    name: str
    spark_class: str
    output_topic: str
    input_types: tuple[str, ...]
    sort_fields: tuple[str, ...]
    # "event": one output record per input event (or per fan-out item); edge cases are traceable by (vin_id, seq).
    # "aggregate": windows/sessions; edge cases are measured through event_count totals.
    kind: str
    fanout: Callable[[dict], int] = field(default=lambda ev: 1)

    @property
    def rust_dir(self) -> Path:
        return RUST_DIR / "jobs" / self.name

    @property
    def rust_ported(self) -> bool:
        return (self.rust_dir / "Cargo.toml").exists()

    @property
    def rust_binary(self) -> Path:
        return RUST_DIR / "target" / "release" / self.name

    @property
    def scala_privacy(self) -> Path:
        return SPARK_DIR / "privacy" / self.name / "privacy.yaml"

    @property
    def rust_privacy(self) -> Path:
        return self.rust_dir / "privacy.yaml"

    @property
    def report_dir(self) -> Path:
        return REPORTS / self.name


JOBS: dict[str, Job] = {j.name: j for j in [
    Job("ota-status", "demo.telemetry.jobs.OtaStatusJob", "ota.status.v1", ("ota",), ("seq",), "event"),
    Job("battery-health", "demo.telemetry.jobs.BatteryHealthAggregator", "battery.health.v1", ("battery",),
        ("window_start",), "aggregate"),
    Job("charging-sessions", "demo.telemetry.jobs.ChargingSessionJob", "charging.sessions.v1", ("charging",),
        ("session_start_ts", "start_seq"), "aggregate"),
    Job("dtc-enrichment", "demo.telemetry.jobs.DtcEnrichmentJob", "dtc.events.v1", ("dtc",), ("seq", "code"),
        "event", fanout=lambda ev: max(1, len(ev.get("codes") or []))),
]}


def get_job(name: str) -> Job:
    if name not in JOBS:
        raise SystemExit(f"unknown JOB={name!r}; known jobs: {', '.join(JOBS)}")
    return JOBS[name]


# --------------------------------------------------------------------------- broker + Kafka I/O


def sh(cmd: list[str] | str, **kw) -> subprocess.CompletedProcess:
    print(f"$ {cmd if isinstance(cmd, str) else ' '.join(cmd)}", flush=True)
    return subprocess.run(cmd, cwd=kw.pop("cwd", ROOT), check=kw.pop("check", True), shell=isinstance(cmd, str), **kw)


def fresh_broker() -> None:
    sh(["docker", "compose", "down", "-v", "--remove-orphans"])
    sh(["docker", "compose", "up", "-d", "--wait"])
    wait_for_broker()


def wait_for_broker(timeout_s: float = 90) -> None:
    deadline = time.time() + timeout_s
    admin = AdminClient({"bootstrap.servers": bootstrap()})
    while True:
        try:
            admin.list_topics(timeout=5)
            return
        except KafkaException:
            if time.time() > deadline:
                raise
            time.sleep(1)


def create_topics(names: Iterable[str], partitions: int = INPUT_PARTITIONS) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap()})
    existing = set(admin.list_topics(timeout=10).topics)
    new = [NewTopic(n, num_partitions=partitions, replication_factor=1) for n in names if n not in existing]
    if not new:
        return
    for name, fut in admin.create_topics(new).items():
        try:
            fut.result()
        except KafkaException as e:  # raced with another creator
            if "TOPIC_ALREADY_EXISTS" not in str(e):
                raise


def topic_message_count(topic: str) -> int:
    c = Consumer({"bootstrap.servers": bootstrap(), "group.id": f"probe-{uuid.uuid4()}"})
    try:
        md = c.list_topics(topic, timeout=10).topics.get(topic)
        if md is None or md.error is not None:
            return 0
        total = 0
        for p in md.partitions:
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            total += hi - lo
        return total
    finally:
        c.close()


def load_recorded(topic: str | None = None, path: Path = RECORDED) -> int:
    """Produce the recorded topic into Kafka, key = vin, preserving file order."""
    topic = topic or input_topic()
    create_topics([topic])
    p = Producer({
        "bootstrap.servers": bootstrap(),
        "enable.idempotence": True,
        "linger.ms": 20,
        "partitioner": "murmur2_random",  # same partitioning as the Java client
    })
    n = 0
    with path.open() as f:
        for line in f:
            line = line.rstrip("\n")
            if not line:
                continue
            ev = json.loads(line)
            while True:
                try:
                    p.produce(topic, key=ev["vin"].encode(), value=line.encode())
                    break
                except BufferError:
                    p.poll(0.1)
            n += 1
            if n % 5000 == 0:
                p.poll(0)
    remaining = p.flush(60)
    if remaining:
        raise RuntimeError(f"{remaining} messages not delivered")
    return n


def consume_all(topic: str, isolation: str = "read_committed", idle_timeout_s: float = 10.0) -> list[tuple[str, str]]:
    """Read a whole topic from the beginning; returns (key, value) strings."""
    c = Consumer({
        "bootstrap.servers": bootstrap(),
        "group.id": f"harness-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "isolation.level": isolation,
        "auto.offset.reset": "earliest",
    })
    out: list[tuple[str, str]] = []
    try:
        md = c.list_topics(topic, timeout=10).topics.get(topic)
        if md is None or md.error is not None:
            return out
        parts = [TopicPartition(topic, p, 0) for p in md.partitions]
        ends = {}
        for tp in parts:
            _, hi = c.get_watermark_offsets(tp, timeout=10)
            ends[tp.partition] = hi
        c.assign([TopicPartition(topic, tp.partition, 0) for tp in parts])
        last_msg = time.time()
        while True:
            msgs = c.consume(1000, timeout=1.0)
            for m in msgs:
                if m.error():
                    raise KafkaException(m.error())
                out.append(((m.key() or b"").decode(), (m.value() or b"").decode()))
            if msgs:
                last_msg = time.time()
            positions = {tp.partition: tp.offset for tp in c.position([TopicPartition(topic, p) for p in ends])}
            if all(positions.get(p, -1) >= hi for p, hi in ends.items() if hi > 0):
                break
            if time.time() - last_msg > idle_timeout_s:
                break
    finally:
        c.close()
    return out


# --------------------------------------------------------------------------- normalisation


def canonical(obj) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def normalise(job: Job, records: list[tuple[str, str]]) -> list[dict]:
    """Sort by key, then the job's natural order (seq / window / session), then canonical value."""
    rows = []
    for key, value in records:
        try:
            v = json.loads(value)
        except json.JSONDecodeError:
            v = {"__unparseable__": value}
        rows.append({"key": key, "value": v})

    def sort_key(r):
        v = r["value"] if isinstance(r["value"], dict) else {}
        return (r["key"], *[(v.get(f) is None, v.get(f) if v.get(f) is not None else 0) for f in job.sort_fields],
                canonical(r["value"]))

    rows.sort(key=sort_key)
    return rows


def write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w") as f:
        for r in rows:
            f.write(canonical(r) + "\n")


def read_jsonl(path: Path) -> list[dict]:
    with path.open() as f:
        return [json.loads(line) for line in f if line.strip()]


def read_manifest() -> dict:
    return json.loads(MANIFEST.read_text())


# --------------------------------------------------------------------------- running the jobs


def spark_command(job: Job) -> list[str]:
    cp_file = SPARK_DIR / "target" / "classpath.txt"
    if not cp_file.exists():
        raise SystemExit("Spark classpath missing: run `make spark-build` first")
    opts = [o for o in (SPARK_DIR / "java-opts.txt").read_text().split() if o]
    return ["java", *opts, "-cp", cp_file.read_text().strip(), job.spark_class]


def run_spark(job: Job, output_topic: str, checkpoint: Path, log: Path) -> float:
    """Run the Spark job with Trigger.AvailableNow until the input is drained. Returns seconds taken."""
    import shutil
    shutil.rmtree(checkpoint, ignore_errors=True)
    log.parent.mkdir(parents=True, exist_ok=True)
    env = {**os.environ, "TRIGGER": "available-now", "OUTPUT_TOPIC": output_topic, "CHECKPOINT_DIR": str(checkpoint)}
    start = time.time()
    with log.open("w") as f:
        rc = subprocess.run(spark_command(job), cwd=ROOT, env=env, stdout=f, stderr=subprocess.STDOUT).returncode
    if rc != 0:
        raise SystemExit(f"Spark job {job.name} failed (exit {rc}); see {log}")
    return time.time() - start


def rust_env(output_topic: str, group: str, **extra: str) -> dict[str, str]:
    return {**os.environ, "OUTPUT_TOPIC": output_topic, "GROUP_ID": group, "TRANSACTIONAL_ID": f"{group}-0",
            "RUN_MODE": "until-drained", "NO_COLOR": "1", **extra}


def run_rust(job: Job, output_topic: str, group: str, log: Path, **extra: str) -> float:
    if not job.rust_binary.exists():
        raise SystemExit(f"{job.rust_binary} missing: run `make rust-build` first")
    log.parent.mkdir(parents=True, exist_ok=True)
    start = time.time()
    with log.open("w") as f:
        rc = subprocess.run([str(job.rust_binary)], cwd=ROOT, env=rust_env(output_topic, group, **extra),
                            stdout=f, stderr=subprocess.STDOUT).returncode
    if rc != 0:
        raise SystemExit(f"Rust job {job.name} failed (exit {rc}); see {log}")
    return time.time() - start


def ensure_input_loaded() -> int:
    """Start the broker if needed and make sure the input topic holds exactly the recorded data."""
    try:
        wait_for_broker(timeout_s=5)
    except KafkaException:
        sh(["docker", "compose", "up", "-d", "--wait"])
        wait_for_broker()
    expected = read_manifest()["total_events"]
    have = topic_message_count(input_topic())
    if have == 0:
        load_recorded()
        have = topic_message_count(input_topic())
    if have != expected:
        raise SystemExit(f"{input_topic()} has {have} messages, expected {expected}: run `make down` and retry")
    return have


def write_result(job: Job, check: str, result: dict) -> None:
    path = job.report_dir / f"{check}.result.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(result, indent=2) + "\n")
