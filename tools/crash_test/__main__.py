"""make crash-test JOB=<job> (Rust only): kill -9 the job while transactions are open, then check the output.

1. clean run: the job processes the recorded topic into <topic>.crash-clean.<run> with no interruptions;
2. crash run: into <topic>.crash.<run>; the process is SIGKILLed at 5 seeded random points, each time right
   after it logged `txn_open` (outputs produced and offsets added, commit pending - the fault-injection hook
   FAULT_PAUSE_BEFORE_COMMIT_MS keeps the transaction open), and restarted; a final run drains the input;
3. both topics are read with read_committed and compared as multisets of (key, value): any extra record is a
   duplicate created by a crash, any missing record is data loss.
Writes reports/<job>/CRASH_TEST.md.
"""
from __future__ import annotations

import argparse
import os
import random
import re
import signal
import subprocess
import sys
import time
from collections import Counter

from tools.common import (
    RUN_DIR, canonical, consume_all, create_topics, ensure_input_loaded, get_job, load_env, normalise, rust_env,
    run_rust, write_result,
)

KILLS = 5
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def crash_once(job, topic, group, kill_at_txn, log_path, extra_env):
    """Start the job, SIGKILL it when the kill_at_txn-th transaction is open. Returns (killed, batch_no)."""
    env = rust_env(topic, group, **extra_env)
    proc = subprocess.Popen([str(job.rust_binary)], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True, bufsize=1)
    opened = 0
    with log_path.open("w") as log:
        for line in proc.stdout:
            log.write(line)
            line = ANSI.sub("", line)
            if " txn_open " in f" {line} ":
                opened += 1
                if opened == kill_at_txn:
                    proc.send_signal(signal.SIGKILL)
                    proc.wait()
                    m = re.search(r"batch=(\d+)", line)
                    log.write(f"### SIGKILL sent with transaction open (batch {m.group(1) if m else '?'})\n")
                    return True, int(m.group(1)) if m else None
    proc.wait()
    return False, None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--job", required=True)
    ap.add_argument("--seed", type=int, default=int(os.environ.get("CRASH_SEED", "7")))
    args = ap.parse_args()
    load_env()
    job = get_job(args.job)
    report = job.report_dir / "CRASH_TEST.md"
    if not job.rust_ported:
        msg = f"Rust job not ported yet: telemetry-rs/jobs/{job.name} does not exist."
        job.report_dir.mkdir(parents=True, exist_ok=True)
        report.write_text(f"# Crash test: {job.name}\n\n**FAIL** - {msg}\n")
        write_result(job, "crash_test", {"check": "crash_test", "passed": False, "reason": msg})
        print(f"ERROR: {msg}", file=sys.stderr)
        return 2

    t0 = time.time()
    input_count = ensure_input_loaded()
    run_id = time.strftime("%Y%m%d%H%M%S")
    clean_topic = f"{job.output_topic}.crash-clean.{run_id}"
    crash_topic = f"{job.output_topic}.crash.{run_id}"
    create_topics([clean_topic, crash_topic])
    run_dir = RUN_DIR / job.name / f"crash-{run_id}"
    run_dir.mkdir(parents=True, exist_ok=True)

    run_rust(job, clean_topic, f"crash-clean-{job.name}-{run_id}", run_dir / "clean.log")

    rng = random.Random(args.seed)
    # Small batches + a pause between "txn_open" and commit: many transactions, each open long enough to kill.
    extra = {"BATCH_MAX_MESSAGES": "500", "FAULT_PAUSE_BEFORE_COMMIT_MS": "300"}
    group = f"crash-{job.name}-{run_id}"
    kills = []
    for i in range(1, KILLS + 1):
        k = rng.randint(1, 12)
        killed, batch = crash_once(job, crash_topic, group, k, run_dir / f"crash-{i}.log", extra)
        kills.append({"n": i, "kill_at_txn": k, "killed": killed, "batch": batch})
        print(f"kill {i}: SIGKILL at transaction #{k} of this incarnation (batch {batch}): "
              f"{'ok' if killed else 'job finished first'}", flush=True)
    run_rust(job, crash_topic, group, run_dir / "final.log", **extra)

    clean = normalise(job, consume_all(clean_topic))
    crashed = normalise(job, consume_all(crash_topic))
    uncommitted_total = len(consume_all(crash_topic, isolation="read_uncommitted"))
    cc, xc = Counter(canonical(r) for r in clean), Counter(canonical(r) for r in crashed)
    extra_recs, missing = xc - cc, cc - xc
    n_dup, n_missing = sum(extra_recs.values()), sum(missing.values())
    all_killed = all(k["killed"] for k in kills)
    passed = n_dup == 0 and n_missing == 0 and all_killed and len(clean) > 0

    def by_unit(rows):
        return Counter((r["key"], *[r["value"].get(f) for f in job.sort_fields]) for r in rows)
    unit_extra = sum((by_unit(crashed) - by_unit(clean)).values())

    lines = [
        f"# Crash test: {job.name}", "",
        f"**Verdict: {'PASS' if passed else 'FAIL'}** - {KILLS} kill -9 with open transactions, "
        f"{n_dup} duplicate(s), {n_missing} missing record(s).", "",
        "> Spark's Kafka sink is at-least-once: a micro-batch that fails part-way is re-sent from the checkpoint, so "
        "downstream consumers can see duplicates. Exactly-once output is a guarantee the Rust version **adds**; "
        "this test checks that guarantee and is not a parity check against Spark.", "",
        "## Setup", "",
        f"- Input: `vehicle.telemetry.raw`, {input_count} records (recorded topic).",
        f"- Clean run: one uninterrupted run into `{clean_topic}`.",
        f"- Crash run into `{crash_topic}`: consumer group `{group}`, stable `transactional.id` `{group}-0`, "
        "BATCH_MAX_MESSAGES=500, FAULT_PAUSE_BEFORE_COMMIT_MS=300 (keeps each transaction open after outputs and "
        f"offsets are sent). Kill points drawn with seed {args.seed}.",
        "- Verification: both topics read from the beginning with `isolation.level=read_committed`, compared as "
        "multisets of (key, canonical value).", "",
        "## Kills", "",
        "| # | Killed at transaction # (this incarnation) | Batch | Transaction open when killed |", "|---|---|---|---|",
        *[f"| {k['n']} | {k['kill_at_txn']} | {k['batch']} | {'yes' if k['killed'] else 'NO - job finished first'} |"
          for k in kills], "",
        "## Results", "",
        "| Check | Value |", "|---|---|",
        f"| Records in clean run (read_committed) | {len(clean)} |",
        f"| Records in crash run (read_committed) | {len(crashed)} |",
        f"| Records physically in crash topic (read_uncommitted, includes aborted) | {uncommitted_total} |",
        f"| Duplicates vs clean run (by key + {', '.join(job.sort_fields)}) | {unit_extra} |",
        f"| Extra records vs clean run | {n_dup} |",
        f"| Missing records vs clean run | {n_missing} |", "",
        "Duplicates that exist in the input (same vin + seq) appear the same number of times in both runs, so "
        "they do not count here.", "",
        f"Logs: `.run/{job.name}/crash-{run_id}/`. Total time {time.time() - t0:.0f} s.", "",
    ]
    job.report_dir.mkdir(parents=True, exist_ok=True)
    report.write_text("\n".join(lines))
    write_result(job, "crash_test", {"check": "crash_test", "passed": passed, "kills": kills, "duplicates": n_dup,
                                     "missing": n_missing, "clean_records": len(clean),
                                     "crash_records": len(crashed), "uncommitted_records": uncommitted_total,
                                     "seconds": round(time.time() - t0, 1)})
    print(f"crash-test {job.name}: {'PASS' if passed else 'FAIL'} (dup={n_dup} missing={n_missing} "
          f"aborted_records_seen={uncommitted_total - len(crashed)}) -> {report}")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
