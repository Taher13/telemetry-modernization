"""Start the Spark and Rust versions of a job against the local broker."""
from __future__ import annotations

import os
import shutil
import subprocess
import time
from pathlib import Path

from tools.jobs import ROOT, SPARK_BIN, Job
from tools.kafka_util import bootstrap

WORK = ROOT / "work"


def base_env() -> dict:
    env = dict(os.environ)
    env.setdefault("KAFKA_BOOTSTRAP", bootstrap())
    if not env.get("VIN_HMAC_KEY"):
        raise SystemExit("VIN_HMAC_KEY is not set (run through make, which loads .env or .env.example)")
    return env


def run_spark(job: Job, output_topic: str, log: Path) -> float:
    if not SPARK_BIN.exists():
        raise SystemExit(f"{SPARK_BIN} missing: run `make spark-build`")
    ckpt = WORK / "checkpoints" / f"spark-{job.name}"
    shutil.rmtree(ckpt, ignore_errors=True)
    env = base_env() | {"OUTPUT_TOPIC": output_topic, "CHECKPOINT_DIR": str(ckpt), "TRIGGER": "available-now"}
    t0 = time.time()
    with log.open("w") as fh:
        rc = subprocess.run([str(SPARK_BIN), job.name], env=env, stdout=fh, stderr=subprocess.STDOUT).returncode
    if rc != 0:
        raise SystemExit(f"Spark job {job.name} failed (exit {rc}); see {log}")
    return time.time() - t0


def rust_env(job: Job, output_topic: str, group: str, **extra: str) -> dict:
    return base_env() | {"OUTPUT_TOPIC": output_topic, "GROUP_ID": group, "EXIT_WHEN_DRAINED": "1",
                         "RUST_LOG": "info,rdkafka=warn"} | extra


def run_rust(job: Job, output_topic: str, group: str, log: Path, **extra: str) -> float:
    if not job.rust_bin.exists():
        raise SystemExit(f"{job.rust_bin} missing: run `make rust-build`")
    t0 = time.time()
    with log.open("w") as fh:
        rc = subprocess.run([str(job.rust_bin)], env=rust_env(job, output_topic, group, **extra), stdout=fh,
                            stderr=subprocess.STDOUT).returncode
    if rc != 0:
        raise SystemExit(f"Rust job {job.name} failed (exit {rc}); see {log}")
    return time.time() - t0
