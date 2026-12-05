"""Registry of the four telemetry jobs and how the harnesses compare their outputs."""
from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

ROOT = Path(__file__).resolve().parents[1]
SPARK_BIN = ROOT / "telemetry-spark" / "target" / "universal" / "stage" / "bin" / "telemetry-spark"


@dataclass(frozen=True)
class Job:
    name: str
    spark_object: str
    event_type: str
    output_topic: str
    # Identity of an output record, used for sorting, duplicate and missing-record checks.
    record_key: Callable[[dict], tuple]
    # How an input event shows up in the output: "record" (one per event), "window", "session".
    shape: str

    @property
    def rust_dir(self) -> Path:
        return ROOT / "telemetry-rs" / "jobs" / self.name

    @property
    def rust_ported(self) -> bool:
        return (self.rust_dir / "Cargo.toml").exists()

    @property
    def rust_bin(self) -> Path:
        return ROOT / "telemetry-rs" / "target" / "release" / self.name

    @property
    def shadow_topic(self) -> str:
        return f"{self.output_topic}.shadow"

    @property
    def spark_privacy(self) -> Path:
        return ROOT / "telemetry-spark" / "privacy" / self.name / "privacy.yaml"

    @property
    def rust_privacy(self) -> Path:
        return self.rust_dir / "privacy.yaml"

    def reports(self) -> Path:
        d = ROOT / "reports" / self.name
        d.mkdir(parents=True, exist_ok=True)
        return d


JOBS = {
    j.name: j
    for j in [
        Job("ota-status", "OtaStatusJob", "ota", "ota.status.v1", lambda v: (v.get("vin_id"), v.get("seq")), "record"),
        Job("battery-health", "BatteryHealthAggregator", "battery", "battery.health.v1",
            lambda v: (v.get("vin_id"), v.get("window_start_ms")), "window"),
        Job("charging-sessions", "ChargingSessionJob", "charging", "charging.sessions.v1",
            lambda v: (v.get("vin_id"), v.get("session_start_ms"), v.get("start_seq")), "session"),
        Job("dtc-enrichment", "DtcEnrichmentJob", "dtc", "dtc.events.v1",
            lambda v: (v.get("vin_id"), v.get("seq"), v.get("code_index")), "record"),
    ]
}


def get_job(name: str | None) -> Job:
    if not name or name not in JOBS:
        raise SystemExit(f"unknown JOB={name!r}; expected one of: {', '.join(JOBS)}")
    return JOBS[name]


def not_ported_message(job: Job) -> str:
    return (f"Rust job not ported yet: {job.name} has no crate at "
            f"{job.rust_dir.relative_to(ROOT)}/ (Spark: {job.spark_object}). "
            f"Port it first (see .agents/skills/port-spark-job/SKILL.md).")


def _canon(x):
    if isinstance(x, float):
        # Floating-point aggregates can differ in the last bits with summation order; compare at 1e-6.
        r = round(x, 6)
        return 0.0 if r == 0 else r
    if isinstance(x, dict):
        return {k: _canon(v) for k, v in x.items()}
    if isinstance(x, list):
        return [_canon(v) for v in x]
    return x


def canonical(value: str) -> str:
    """Canonical JSON: sorted keys, no whitespace, floats rounded to 6 decimals, ints stay ints."""
    return json.dumps(_canon(json.loads(value)), sort_keys=True, separators=(",", ":"))


def normalise(records: list[dict], job: Job) -> list[dict]:
    out = []
    for r in records:
        c = canonical(r["value"])
        out.append({"key": r["key"], "partition": r["partition"], "value": c, "_id": job.record_key(json.loads(c))})
    out.sort(key=lambda r: (tuple("" if v is None else str(v).zfill(20) for v in r["_id"]), r["value"]))
    return out
