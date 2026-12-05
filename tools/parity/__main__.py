"""make parity JOB=<job>: replay the recorded topic through the Spark job and the Rust port, diff the outputs.

Steps: fresh broker -> load recorded input -> Spark (Trigger.AvailableNow) writes <topic> -> Rust
(--until-drained) writes <topic>.shadow -> read both with read_committed -> normalise -> diff.
Writes reports/<job>/PARITY_REPORT.md. Exit 0 only if the outputs are identical.
"""
from __future__ import annotations

import argparse
import sys
import time
from collections import Counter

from tools.common import (
    MANIFEST, RECORDED, RUN_DIR, canonical, consume_all, create_topics, fresh_broker, get_job, input_topic, load_env,
    load_recorded, normalise, read_manifest, run_rust, run_spark, topic_message_count, vin_id, write_jsonl,
    write_result,
)

MAX_EXAMPLES = 20


def edge_case_rows(job, manifest, spark_rows, rust_rows):
    """How each injected edge case came out in each version."""
    import json
    edge = {k: [r for r in v if r["type"] in job.input_types] for k, v in manifest["edge_cases"].items()}
    if job.kind != "event":
        def total(rows):
            return sum(int(r["value"].get("event_count", 0)) for r in rows)
        n_in = sum(manifest["events_by_type"].get(t, 0) for t in job.input_types)
        return [
            ("Input events of this type", n_in, n_in),
            ("Injected out-of-order / duplicates / late", f"{len(edge['out_of_order'])} / {len(edge['duplicates'])} / "
             f"{len(edge['late'])}", "same input"),
            ("Sum of event_count over all output records", total(spark_rows), total(rust_rows)),
            ("Input events not counted (dropped late + de-duplicated)", n_in - total(spark_rows),
             n_in - total(rust_rows)),
        ]

    fanout = {}
    with RECORDED.open() as f:
        for line in f:
            ev = json.loads(line)
            fanout.setdefault((ev["vin"], ev["seq"]), job.fanout(ev))

    def occurrences(rows):
        return Counter((r["key"], r["value"].get("seq")) for r in rows)

    result = []
    for label, rows in (("spark", spark_rows), ("rust", rust_rows)):
        occ = occurrences(rows)

        def n(ref):
            return occ[(vin_id(ref["vin"]), ref["seq"])] // fanout[(ref["vin"], ref["seq"])]
        ooo = edge["out_of_order"]
        dup = edge["duplicates"]
        late = edge["late"]
        result.append({
            "version": label,
            "out_of_order": f"{sum(1 for r in ooo if n(r) >= 1)}/{len(ooo)} emitted",
            "duplicates": f"{sum(1 for r in dup if n(r) == 2)}/{len(dup)} emitted twice, "
                          f"{sum(1 for r in dup if n(r) == 1)} once",
            "late": f"{sum(1 for r in late if n(r) >= 1)}/{len(late)} kept, {sum(1 for r in late if n(r) == 0)} dropped",
        })
    s, r = result
    return [
        ("Out-of-order (arrive <= 2 min behind)", s["out_of_order"], r["out_of_order"]),
        ("Exact duplicates (same vin + seq)", s["duplicates"], r["duplicates"]),
        ("Late (>= 30 min behind max event time)", s["late"], r["late"]),
    ]


def not_ported(job) -> int:
    msg = (f"Rust job not ported yet: {job.rust_dir.relative_to(job.rust_dir.parents[2])} does not exist. "
           f"Port {job.spark_class} first (see .agents/skills/port-spark-job/SKILL.md).")
    job.report_dir.mkdir(parents=True, exist_ok=True)
    (job.report_dir / "PARITY_REPORT.md").write_text(f"# Parity report: {job.name}\n\n**FAIL** - {msg}\n")
    write_result(job, "parity", {"check": "parity", "passed": False, "reason": msg})
    print(f"ERROR: {msg}", file=sys.stderr)
    return 2


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--job", required=True)
    args = ap.parse_args()
    load_env()
    job = get_job(args.job)
    if not job.rust_ported:
        return not_ported(job)

    t0 = time.time()
    manifest = read_manifest()
    fresh_broker()
    shadow = f"{job.output_topic}.shadow"
    create_topics([job.output_topic, shadow])
    loaded = load_recorded()
    input_count = topic_message_count(input_topic())
    if input_count != manifest["total_events"]:
        raise SystemExit(f"loaded {input_count} events, manifest says {manifest['total_events']}")

    run_dir = RUN_DIR / job.name
    spark_s = run_spark(job, job.output_topic, run_dir / "spark-checkpoint", run_dir / "spark.log")
    rust_s = run_rust(job, shadow, f"parity-{job.name}", run_dir / "rust.log")

    spark_rows = normalise(job, consume_all(job.output_topic))
    rust_rows = normalise(job, consume_all(shadow))
    out_dir = job.report_dir / "parity"
    write_jsonl(out_dir / "spark.jsonl", spark_rows)
    write_jsonl(out_dir / "rust.jsonl", rust_rows)

    sc, rc = Counter(canonical(r) for r in spark_rows), Counter(canonical(r) for r in rust_rows)
    only_spark, only_rust = sc - rc, rc - sc
    n_diff = sum(only_spark.values()) + sum(only_rust.values())
    examples = [("only in Spark", k) for k in sorted(only_spark)][:MAX_EXAMPLES]
    examples += [("only in Rust", k) for k in sorted(only_rust)][:MAX_EXAMPLES - len(examples)]
    passed = n_diff == 0
    edge_rows = edge_case_rows(job, manifest, spark_rows, rust_rows)

    lines = [
        f"# Parity report: {job.name}", "",
        f"**Verdict: {'PASS' if passed else 'FAIL'}** - {n_diff} difference(s) between Spark and Rust output.", "",
        "## Run", "",
        "| | Spark (`" + job.spark_class.rsplit('.', 1)[-1] + "`) | Rust (`telemetry-rs/jobs/" + job.name + "`) |",
        "|---|---|---|",
        f"| Input topic | `{manifest['topic']}` ({input_count} records) | same |",
        f"| Output topic | `{job.output_topic}` | `{shadow}` |",
        f"| Mode | Trigger.AvailableNow | --until-drained, Kafka transactions |",
        f"| Runtime | {spark_s:.1f} s | {rust_s:.1f} s |",
        f"| Output records (read_committed) | {len(spark_rows)} | {len(rust_rows)} |", "",
        f"Input: {loaded} records loaded from `data/recorded/vehicle.telemetry.raw.jsonl` "
        f"(sha256 `{manifest['sha256'][:16]}...`, seed {manifest['seed']}), "
        f"{manifest['vin_count']} VINs, by type: " +
        ", ".join(f"{k} {v}" for k, v in manifest["events_by_type"].items()) + ", plus 1 sentinel.", "",
        "Normalisation: records sorted by key, then " + ", ".join(job.sort_fields) +
        ", values compared as canonical JSON (sorted keys); compared as multisets so duplicates count.", "",
        "## Edge cases", "",
        "| Edge case | Spark | Rust |", "|---|---|---|",
        *[f"| {a} | {b} | {c} |" for a, b, c in edge_rows],
        "| Sentinel `ZZZ00000000000000` in output | "
        f"{sum(1 for r in spark_rows if r['key'] == vin_id('ZZZ00000000000000'))} | "
        f"{sum(1 for r in rust_rows if r['key'] == vin_id('ZZZ00000000000000'))} |", "",
        "## Differences", "",
    ]
    if passed:
        lines.append("None.")
    else:
        lines.append(f"{n_diff} differing record(s); first {len(examples)}:")
        lines += ["", "| Side | Record |", "|---|---|"] + [f"| {side} | `{rec}` |" for side, rec in examples]
    lines += ["", f"Normalised outputs: `reports/{job.name}/parity/spark.jsonl`, `reports/{job.name}/parity/rust.jsonl`. "
              f"Total parity time {time.time() - t0:.0f} s.", ""]
    (job.report_dir / "PARITY_REPORT.md").write_text("\n".join(lines))
    write_result(job, "parity", {"check": "parity", "passed": passed, "differences": n_diff,
                                 "spark_records": len(spark_rows), "rust_records": len(rust_rows),
                                 "input_records": input_count, "seconds": round(time.time() - t0, 1)})
    print(f"parity {job.name}: {'PASS' if passed else 'FAIL'} ({n_diff} differences, "
          f"spark={len(spark_rows)} rust={len(rust_rows)}) -> {job.report_dir / 'PARITY_REPORT.md'}")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
