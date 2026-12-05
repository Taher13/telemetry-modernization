"""make privacy JOB=<job>: compare the Scala and Rust privacy manifests and scan the parity output.

Fails on: a personal-data field read or written by Rust but not by Scala, any change of the VIN or location
transformation, any change of output topics, or any raw VIN / precise coordinate in either output.
Writes reports/<job>/PRIVACY_DIFF.md. Needs the parity output (run `make parity JOB=<job>` first).
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

import yaml

from tools.common import get_job, load_env, read_jsonl, write_result

VIN_RE = re.compile(r"(?<![A-Za-z0-9])[A-HJ-NPR-Z0-9]{17}(?![A-Za-z0-9])")
COORD_KEY_RE = re.compile(r"(^|_)(lat|lon|lng|latitude|longitude|coord|coords|coordinates)($|_)", re.I)
COORD_PAIR_RE = re.compile(r"-?\d{1,3}\.\d{3,}\s*[,; ]\s*-?\d{1,3}\.\d{3,}")
PERSONAL = yaml.safe_load((Path(__file__).parent / "personal_fields.yaml").read_text())["personal_fields"]


def decimals(x) -> int:
    s = repr(float(x))
    return 0 if "e" in s or "." not in s else len(s.split(".")[1].rstrip("0"))


def scan(rows: list[dict]) -> dict:
    vins, coords = [], []

    def walk(path, v):
        if isinstance(v, dict):
            for k, x in v.items():
                walk(f"{path}.{k}" if path else k, x)
        elif isinstance(v, list):
            for x in v:
                walk(path, x)
        elif isinstance(v, str):
            vins.extend((path, m) for m in VIN_RE.findall(v))
            coords.extend((path, m) for m in COORD_PAIR_RE.findall(v))
        elif isinstance(v, (int, float)) and not isinstance(v, bool):
            leaf = path.rsplit(".", 1)[-1]
            if COORD_KEY_RE.search(leaf) and decimals(v) > 2:
                coords.append((path, v))

    for r in rows:
        walk("key", r["key"])
        walk("value", r["value"])
    return {"records": len(rows), "raw_vins": vins, "precise_coordinates": coords}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--job", required=True)
    args = ap.parse_args()
    load_env()
    job = get_job(args.job)
    report = job.report_dir / "PRIVACY_DIFF.md"
    job.report_dir.mkdir(parents=True, exist_ok=True)

    def fail_early(msg):
        report.write_text(f"# Privacy diff: {job.name}\n\n**Verdict: FAIL** - {msg}\n")
        write_result(job, "privacy", {"check": "privacy", "passed": False, "reason": msg})
        print(f"ERROR: {msg}", file=sys.stderr)
        return 2

    if not job.rust_ported:
        return fail_early(f"Rust job not ported yet: telemetry-rs/jobs/{job.name} does not exist.")
    if not job.rust_privacy.exists():
        return fail_early(f"{job.rust_privacy} is missing: every port must ship a privacy.yaml.")
    scala = yaml.safe_load(job.scala_privacy.read_text())
    rust = yaml.safe_load(job.rust_privacy.read_text())

    rows, failures, warnings = [], [], []

    def compare_set(attr):
        s, r = set(scala.get(attr) or []), set(rust.get(attr) or [])
        added, removed = sorted(r - s), sorted(s - r)
        new_personal = [f for f in added if f in PERSONAL]
        if new_personal:
            status = f"FAIL: new personal-data field(s) {', '.join(new_personal)}"
            failures.append(f"{attr}: {status}")
        elif added:
            status = f"WARN: new non-personal field(s) {', '.join(added)}"
            warnings.append(f"{attr}: {status}")
        elif removed:
            status = f"OK (Rust drops {', '.join(removed)})"
        else:
            status = "OK, identical"
        rows.append((attr, ", ".join(sorted(s)), ", ".join(sorted(r)), status))

    def compare_value(label, s, r, fail_msg):
        if s == r:
            rows.append((label, str(s), str(r), "OK, identical"))
        else:
            rows.append((label, str(s), str(r), f"FAIL: {fail_msg}"))
            failures.append(f"{label}: {s} -> {r}")

    compare_set("fields_read")
    compare_set("fields_written")
    for k in ("vin", "location"):
        compare_value(f"transformation.{k}", (scala.get("transformations") or {}).get(k),
                      (rust.get("transformations") or {}).get(k), "transformation changed")
    compare_value("output_topics", sorted(scala.get("output_topics") or []), sorted(rust.get("output_topics") or []),
                  "output topics changed")
    compare_value("input_topics", sorted(scala.get("input_topics") or []), sorted(rust.get("input_topics") or []),
                  "input topics changed")
    personal_written = sorted(f for f in rust.get("fields_written") or [] if f in PERSONAL)
    rows.append(("personal data written (Rust)", ", ".join(sorted(f for f in scala.get("fields_written") or []
                                                                  if f in PERSONAL)),
                 ", ".join(personal_written), "info"))

    parity_dir = job.report_dir / "parity"
    if not (parity_dir / "spark.jsonl").exists() or not (parity_dir / "rust.jsonl").exists():
        return fail_early(f"no parity output in {parity_dir}: run `make parity JOB={job.name}` first.")
    scans = {side: scan(read_jsonl(parity_dir / f"{side}.jsonl")) for side in ("spark", "rust")}
    for side, s in scans.items():
        if s["raw_vins"]:
            failures.append(f"{side} output contains {len(s['raw_vins'])} raw VIN(s)")
        if s["precise_coordinates"]:
            failures.append(f"{side} output contains {len(s['precise_coordinates'])} precise coordinate(s)")
        if s["records"] == 0:
            warnings.append(f"{side} output is empty; the scan proves nothing")

    passed = not failures
    lines = [
        f"# Privacy diff: {job.name}", "",
        f"**Verdict: {'PASS' if passed else 'FAIL'}** - "
        + ("no new personal data, no transformation change, no raw VIN or precise coordinate in output."
           if passed else f"{len(failures)} problem(s) found."), "",
        "## Manifests", "",
        f"`{job.scala_privacy.relative_to(job.scala_privacy.parents[3])}` vs "
        f"`{job.rust_privacy.relative_to(job.rust_privacy.parents[3])}`", "",
        "| Attribute | Scala (Spark) | Rust | Status |", "|---|---|---|---|",
        *[f"| {a} | {s} | {r} | {st} |" for a, s, r, st in rows], "",
        "## Output scan (parity run)", "",
        "| | Spark output | Rust output |", "|---|---|---|",
        f"| Records scanned (keys + values) | {scans['spark']['records']} | {scans['rust']['records']} |",
        f"| Raw VINs (17-char VIN pattern) | {len(scans['spark']['raw_vins'])} | {len(scans['rust']['raw_vins'])} |",
        f"| Coordinates with > 2 decimal places | {len(scans['spark']['precise_coordinates'])} | "
        f"{len(scans['rust']['precise_coordinates'])} |", "",
    ]
    for side, s in scans.items():
        for kind in ("raw_vins", "precise_coordinates"):
            for path, val in s[kind][:5]:
                lines.append(f"- {side} {kind}: `{path}` = `{val}`")
    if failures:
        lines += ["", "## Failures", "", *[f"- {f}" for f in failures]]
    if warnings:
        lines += ["", "## Warnings", "", *[f"- {w}" for w in warnings]]
    lines += ["", f"Retention notes (Scala): {scala.get('retention_notes', '').strip()}", "",
              f"Retention notes (Rust): {rust.get('retention_notes', '').strip()}", ""]
    report.write_text("\n".join(lines))
    write_result(job, "privacy", {"check": "privacy", "passed": passed, "failures": failures, "warnings": warnings})
    print(f"privacy {job.name}: {'PASS' if passed else 'FAIL'} -> {report}")
    for f in failures:
        print(f"  FAIL {f}", file=sys.stderr)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
