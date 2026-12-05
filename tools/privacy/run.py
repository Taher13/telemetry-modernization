#!/usr/bin/env python3
"""Privacy diff: compare the Spark and Rust privacy manifests and scan the actual parity outputs.

    make privacy JOB=<job>      (run `make parity JOB=<job>` first; it writes reports/<job>/outputs/)

Fails on: a personal-data field the Spark job does not write, any change in VIN or location
transformation, a raw VIN in any output key or value, or a coordinate with more than 2 decimal places.
Writes reports/<job>/PRIVACY_DIFF.md.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools.jobs import ROOT, get_job, not_ported_message  # noqa: E402

# Fields that identify a vehicle or locate it, in raw or derived form.
PERSONAL_FIELDS = {"vin", "vin_id", "lat", "lon", "latitude", "longitude", "geohash5", "location"}
COORD_FIELDS = {"lat", "lon", "lng", "latitude", "longitude"}
VIN_RE = re.compile(r"(?<![A-Za-z0-9])[A-HJ-NPR-Z0-9]{17}(?![A-Za-z0-9])")
PRECISE_RE = re.compile(r"-?\d{1,3}\.\d{3,}")
VALID = {"vin": {"raw", "hmac", "none"}, "location": {"none", "raw", "geohash5"}}


def load_manifest(path: Path) -> dict:
    m = yaml.safe_load(path.read_text())
    for k in ("job", "implementation", "fields_read", "fields_written", "vin", "location", "output_topics",
              "retention"):
        if k not in m:
            raise SystemExit(f"{path}: missing key {k!r}")
    for k, allowed in VALID.items():
        if m[k] not in allowed:
            raise SystemExit(f"{path}: {k} must be one of {sorted(allowed)}, got {m[k]!r}")
    return m


def scan_outputs(path: Path) -> dict:
    found = {"records": 0, "raw_vin": [], "precise_coord": []}
    if not path.exists():
        return found | {"missing": True}

    def walk(obj, where):
        if isinstance(obj, dict):
            for k, v in obj.items():
                if k in COORD_FIELDS and isinstance(v, (int, float)) and not isinstance(v, bool):
                    if len(repr(float(v)).split(".")[1].rstrip("0")) > 2:
                        found["precise_coord"].append(f"{where}.{k}={v}")
                walk(v, f"{where}.{k}")
        elif isinstance(obj, list):
            for i, v in enumerate(obj):
                walk(v, f"{where}[{i}]")
        elif isinstance(obj, str):
            if VIN_RE.search(obj):
                found["raw_vin"].append(f"{where}={obj}")
            if PRECISE_RE.fullmatch(obj.strip()) and "." in obj:
                found["precise_coord"].append(f"{where}={obj}")

    for n, line in enumerate(path.open(), 1):
        rec = json.loads(line)
        found["records"] += 1
        walk(rec.get("key") or "", f"line {n} key")
        walk(json.loads(rec["value"]), f"line {n} value")
    return found


def personal(fields: list[str]) -> set[str]:
    return set(fields) & PERSONAL_FIELDS


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("job")
    args = ap.parse_args()
    job = get_job(args.job)
    report = job.reports() / "PRIVACY_DIFF.md"
    if not job.rust_ported:
        msg = not_ported_message(job)
        report.write_text(f"# Privacy diff: {job.name}\n\n**FAIL: {msg}**\n")
        print(f"FAIL: {msg}", file=sys.stderr)
        return 2
    for p in (job.spark_privacy, job.rust_privacy):
        if not p.exists():
            print(f"FAIL: missing privacy manifest {p.relative_to(ROOT)}", file=sys.stderr)
            return 1
    spark, rust = load_manifest(job.spark_privacy), load_manifest(job.rust_privacy)

    failures, warnings, rows = [], [], []

    def compare(label, a, b, fail=True):
        same = a == b
        rows.append((label, a, b, "same" if same else ("**FAIL**" if fail else "review")))
        if not same:
            (failures if fail else warnings).append(f"{label}: Spark {a!r} vs Rust {b!r}")

    compare("VIN transformation", spark["vin"], rust["vin"])
    compare("Location transformation", spark["location"], rust["location"])
    new_pd = sorted(personal(rust["fields_written"]) - personal(spark["fields_written"]))
    rows.append(("Personal-data fields written", sorted(personal(spark["fields_written"])),
                 sorted(personal(rust["fields_written"])), f"**FAIL** new: {new_pd}" if new_pd else "no new fields"))
    if new_pd:
        failures.append(f"new personal-data fields written by Rust: {new_pd}")
    compare("Fields written", sorted(spark["fields_written"]), sorted(rust["fields_written"]), fail=False)
    compare("Fields read", sorted(spark["fields_read"]), sorted(rust["fields_read"]), fail=False)
    compare("Output topics", spark["output_topics"], rust["output_topics"], fail=False)
    compare("Retention", spark["retention"].strip(), rust["retention"].strip(), fail=False)
    if rust["vin"] == "raw" or rust["location"] == "raw":
        failures.append("Rust manifest declares raw VIN or raw location output")

    out_dir = job.reports() / "outputs"
    scans = {side: scan_outputs(out_dir / f"{side}.jsonl") for side in ("spark", "rust")}
    for side, s in scans.items():
        if s.get("missing"):
            failures.append(f"no {side} parity output at {out_dir.relative_to(ROOT)}/{side}.jsonl "
                            f"(run `make parity JOB={job.name}` first)")
        if s["raw_vin"]:
            failures.append(f"{len(s['raw_vin'])} raw VIN(s) in {side} output")
        if s["precise_coord"]:
            failures.append(f"{len(s['precise_coord'])} precise coordinate(s) in {side} output")

    ok = not failures
    lines = [f"# Privacy diff: {job.name}", "", f"**Verdict: {'PASS' if ok else 'FAIL'}**", "",
             f"Manifests: `{job.spark_privacy.relative_to(ROOT)}` (Spark) vs `{job.rust_privacy.relative_to(ROOT)}` "
             "(Rust).", "", "## Manifest comparison", "", "| Check | Spark | Rust | Result |", "|---|---|---|---|"]
    lines += [f"| {label} | {a} | {b} | {res} |" for label, a, b, res in rows]
    lines += ["", "## Output scan", "",
              "Scanned every key and value in the parity outputs for 17-character VIN patterns and for "
              "coordinates with more than 2 decimal places.", "",
              "| Output | Records scanned | Raw VINs | Precise coordinates |", "|---|---|---|---|"]
    for side, s in scans.items():
        lines.append(f"| {side} | {s['records']} | {len(s['raw_vin'])} | {len(s['precise_coord'])} |")
    examples = [x for s in scans.values() for x in (s["raw_vin"] + s["precise_coord"])[:5]]
    if examples:
        lines += ["", "Examples:", ""] + [f"- `{x}`" for x in examples[:10]]
    if failures:
        lines += ["", "## Failures", ""] + [f"- {f}" for f in failures]
    if warnings:
        lines += ["", "## Differences to review (not blocking)", ""] + [f"- {w}" for w in warnings]
    lines.append("")
    report.write_text("\n".join(lines))
    print(f"[privacy] {'PASS' if ok else 'FAIL'} -> {report}")
    for f in failures:
        print(f"  FAIL: {f}", file=sys.stderr)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
