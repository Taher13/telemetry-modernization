#!/usr/bin/env python3
"""Replay parity: run the Spark job and its Rust port on the same recorded input and diff the outputs.

    make parity JOB=<job>

Writes reports/<job>/PARITY_REPORT.md and exits non-zero on any difference (or if the job is not ported).
Use --spark-only to just capture the Spark baseline (useful while porting).
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools.jobs import Job, get_job, normalise, not_ported_message  # noqa: E402
from tools.kafka_util import (MANIFEST, RAW_TOPIC, RECORDED, create_topics, fresh_broker,  # noqa: E402
                              load_recorded, read_topic)
from tools.runners import WORK, run_rust, run_spark  # noqa: E402
from tools.vin import vin_id  # noqa: E402

MAX_EXAMPLES = 20


def load_inputs(job: Job) -> list[dict]:
    return [e for e in (json.loads(line) for line in RECORDED.open()) if e["type"] == job.event_type]


def edge_case_table(job: Job, manifest: dict, outputs: dict[str, list[dict]]) -> list[tuple[str, int, dict[str, str]]]:
    """For each injected edge case, how each implementation handled the affected events of this job's type."""
    inputs = load_inputs(job)
    copies = Counter((e["vin"], e["seq"]) for e in inputs)
    by_vin = defaultdict(list)
    for e in inputs:
        by_vin[e["vin"]].append(e)
    late_ids = {(c["vin"], c["seq"]) for c in manifest["edge_cases"]["late"]}
    rows = []
    for category in ("out_of_order", "duplicate", "late"):
        events = [c for c in manifest["edge_cases"][category] if c["type"] == job.event_type]
        cells = {}
        for side, recs in outputs.items():
            values = [json.loads(r["value"]) for r in recs]
            cells[side] = summarise(job, category, events, values, copies, by_vin, late_ids)
        rows.append((category, len(events), cells))
    return rows


def summarise(job, category, events, values, copies, by_vin, late_ids) -> str:
    if not events:
        return "n/a (no such events of this type)"
    tally = Counter()
    if job.shape == "record":
        per_event = Counter((v["vin_id"], v["seq"]) for v in values)
        fan_out = Counter()  # output records per single input copy (dtc emits one per code)
        for e in load_cache(job):
            fan_out[(e["vin"], e["seq"])] = len(e.get("codes") or [None]) if job.event_type == "dtc" else 1
        for c in events:
            n = per_event[(vin_id(c["vin"]), c["seq"])] // max(1, fan_out[(c["vin"], c["seq"])])
            if category == "duplicate":
                tally["both copies emitted" if n >= 2 else "deduplicated" if n == 1 else "dropped"] += 1
            else:
                tally["emitted" if n >= 1 else "dropped"] += 1
    elif job.shape == "window":
        windows = {(v["vin_id"], v["window_start_ms"]): v["event_count"] for v in values}
        for c in events:
            w = c["event_ts"] - c["event_ts"] % 300_000
            evs = [e for e in by_vin[c["vin"]] if w <= e["event_ts"] < w + 300_000]
            all_copies = sum(copies[(e["vin"], e["seq"])] for e in evs)
            late = sum(copies[(e["vin"], e["seq"])] for e in evs if (e["vin"], e["seq"]) in late_ids)
            dups = sum(copies[(e["vin"], e["seq"])] - 1 for e in evs)
            got = windows.get((vin_id(c["vin"]), w))
            if got is None:
                tally["window not emitted"] += 1
            elif category == "late":
                tally["dropped" if got in (all_copies - late, all_copies - late - dups) else
                      "counted" if got in (all_copies, all_copies - dups) else "unclear"] += 1
            elif category == "duplicate":
                tally["counted twice" if got in (all_copies, all_copies - late) else
                      "deduplicated" if got in (all_copies - dups, all_copies - dups - late) else "unclear"] += 1
            else:
                tally["counted" if got >= all_copies - late - dups else "unclear"] += 1
    else:  # session
        sessions = defaultdict(list)
        for v in values:
            sessions[v["vin_id"]].append(v)
        for c in events:
            hit = [s for s in sessions[vin_id(c["vin"])] if s["start_seq"] <= c["seq"] <= s["end_seq"]]
            if not hit:
                tally["not in any session"] += 1
                continue
            s = hit[0]
            distinct = len({e["seq"] for e in by_vin[c["vin"]] if s["start_seq"] <= e["seq"] <= s["end_seq"]})
            on_time = len({e["seq"] for e in by_vin[c["vin"]] if s["start_seq"] <= e["seq"] <= s["end_seq"]
                           and (e["vin"], e["seq"]) not in late_ids})
            if category == "duplicate":
                tally["deduplicated" if s["event_count"] <= distinct else "counted twice"] += 1
            elif category == "late":
                tally["dropped" if s["event_count"] == on_time and on_time < distinct else
                      "counted" if s["event_count"] >= distinct else "unclear"] += 1
            else:
                tally["in session"] += 1
    return ", ".join(f"{n} {label}" for label, n in tally.most_common())


_cache: dict[str, list[dict]] = {}


def load_cache(job: Job) -> list[dict]:
    if job.name not in _cache:
        _cache[job.name] = load_inputs(job)
    return _cache[job.name]


def write_outputs(job: Job, side: str, recs: list[dict]) -> None:
    d = job.reports() / "outputs"
    d.mkdir(exist_ok=True)
    with (d / f"{side}.jsonl").open("w") as fh:
        for r in recs:
            fh.write(json.dumps({"key": r["key"], "partition": r["partition"], "value": r["value"]}) + "\n")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("job")
    ap.add_argument("--spark-only", action="store_true")
    args = ap.parse_args()
    job = get_job(args.job)
    report = job.reports() / "PARITY_REPORT.md"

    if not job.rust_ported and not args.spark_only:
        msg = not_ported_message(job)
        report.write_text(f"# Parity report: {job.name}\n\n**FAIL: {msg}**\n")
        print(f"FAIL: {msg}", file=sys.stderr)
        return 2

    manifest = json.loads(MANIFEST.read_text())
    t_start = time.time()
    mode = fresh_broker()
    spark_topic, rust_topic = job.output_topic, job.shadow_topic
    create_topics([RAW_TOPIC, spark_topic, rust_topic])
    n_in = load_recorded()
    WORK.mkdir(exist_ok=True)
    print(f"[parity] loaded {n_in} records; running Spark {job.spark_object}...", flush=True)
    t_spark = run_spark(job, spark_topic, WORK / f"spark-{job.name}.log")
    outputs = {"Spark": normalise(read_topic(spark_topic), job)}
    write_outputs(job, "spark", outputs["Spark"])
    if args.spark_only:
        print(f"[parity] Spark baseline: {len(outputs['Spark'])} records in {t_spark:.0f}s -> "
              f"{job.reports() / 'outputs' / 'spark.jsonl'}")
        return 0
    print(f"[parity] Spark done in {t_spark:.0f}s; running Rust {job.name}...", flush=True)
    t_rust = run_rust(job, rust_topic, f"parity-{job.name}-rs", WORK / f"rust-{job.name}.log")
    outputs["Rust"] = normalise(read_topic(rust_topic), job)
    write_outputs(job, "rust", outputs["Rust"])

    # A record is its (key, value) pair: a value published under the wrong key is a difference.
    spark_vals = Counter((r["key"], r["value"]) for r in outputs["Spark"])
    rust_vals = Counter((r["key"], r["value"]) for r in outputs["Rust"])
    only_spark = list((spark_vals - rust_vals).elements())
    only_rust = list((rust_vals - spark_vals).elements())
    spark_parts = {(r["key"], r["partition"]) for r in outputs["Spark"]}
    rust_parts = {(r["key"], r["partition"]) for r in outputs["Rust"]}
    key_partition_diffs = len({k for k, _ in spark_parts ^ rust_parts})
    sentinel_id = vin_id(manifest["sentinel"]["vin"])
    sentinel_hits = {side: sum(sentinel_id in r["value"] or r["key"] == sentinel_id for r in recs)
                     for side, recs in outputs.items()}
    differences = len(only_spark) + len(only_rust) + key_partition_diffs + sum(sentinel_hits.values())
    ok = differences == 0

    lines = [f"# Parity report: {job.name}", "",
             f"**Verdict: {'PASS' if ok else 'FAIL'}** ({differences} difference{'s' if differences != 1 else ''})", "",
             f"Spark `{job.spark_object}` -> `{spark_topic}`, Rust `telemetry-rs/jobs/{job.name}` -> `{rust_topic}`. "
             f"Both read the same recorded topic on a fresh broker ({mode}); outputs were read with "
             "`isolation.level=read_committed`, canonicalised (sorted keys, floats rounded to 6 decimals) and "
             "compared as multisets, sorted by record identity.", "",
             "## Counts", "", "| | Records |", "|---|---|",
             f"| Input (`{RAW_TOPIC}`) | {n_in} |",
             f"| Input events of type `{job.event_type}` | {len(load_cache(job))} |",
             f"| Spark output | {len(outputs['Spark'])} |",
             f"| Rust output | {len(outputs['Rust'])} |",
             f"| Only in Spark | {len(only_spark)} |",
             f"| Only in Rust | {len(only_rust)} |",
             f"| Keys on a different partition | {key_partition_diffs} |",
             f"| Sentinel output (must be 0) | Spark {sentinel_hits['Spark']}, Rust {sentinel_hits['Rust']} |", "",
             f"Run time: Spark {t_spark:.0f}s, Rust {t_rust:.1f}s, total {time.time() - t_start:.0f}s.", ""]
    if not ok:
        lines += ["## Differences (up to 20 examples)", ""]
        for side, vals in (("only in Spark", only_spark), ("only in Rust", only_rust)):
            for k, v in vals[: MAX_EXAMPLES // 2]:
                lines.append(f"- {side}: key `{k}` value `{v}`")
        lines.append("")
    lines += ["## Edge cases", "",
              "Counts come from `data/recorded/manifest.json`, restricted to events of type "
              f"`{job.event_type}`.", "", "| Edge case | Events | Spark | Rust |", "|---|---|---|---|"]
    for category, n, cells in edge_case_table(job, manifest, outputs):
        lines.append(f"| {category.replace('_', '-')} | {n} | {cells['Spark']} | {cells['Rust']} |")
    lines += ["", f"Sentinel (`{manifest['sentinel']['vin']}`): output suppressed by both versions."
              if sentinel_hits["Spark"] == sentinel_hits["Rust"] == 0 else "Sentinel output found: FAIL", ""]
    report.write_text("\n".join(lines))
    print(f"[parity] {'PASS' if ok else 'FAIL'}: {differences} differences -> {report}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
