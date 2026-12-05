#!/usr/bin/env python3
"""Crash test for a Rust job: kill -9 it while transactions are open, restart, and prove exactly-once output.

    make crash-test JOB=<job>

1. Clean run: the job processes the recorded topic once, uninterrupted.
2. Crash run: same input, fresh consumer group and output topic. The job is killed with SIGKILL at 5
   seeded random points, each time after it has produced a transaction's records but before it commits,
   then restarted. A final restart runs to the end of the input.
3. Both outputs are read with isolation.level=read_committed and compared record by record.

Writes reports/<job>/CRASH_TEST.md; exits non-zero on any duplicate or missing record.
"""
from __future__ import annotations

import argparse
import os
import random
import signal
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from tools.jobs import get_job, normalise, not_ported_message  # noqa: E402
from tools.kafka_util import RAW_TOPIC, create_topics, fresh_broker, load_recorded, read_topic  # noqa: E402
from tools.runners import WORK, run_rust, rust_env  # noqa: E402

SEED = 4242
KILLS = 5
BATCH = "200"      # input records per transaction during the crash run (about 240 transactions)
HOLD_MS = "300"    # keep each transaction open this long after producing, so the kill lands inside it


def crash_once(job, topic: str, group: str, kill_after_txns: int, delay_s: float, log: Path) -> dict:
    env = rust_env(job, topic, group, BATCH_MAX_RECORDS=BATCH, TXN_HOLD_MS=HOLD_MS)
    proc = subprocess.Popen([str(job.rust_bin)], env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                            text=True)
    produced = committed = 0
    open_txn = None
    killed = threading.Event()
    with log.open("a") as fh:
        for line in proc.stdout:
            fh.write(line)
            if "txn_committed" in line:
                committed += 1
                open_txn = None
            elif "txn_produced" in line:
                produced += 1
                open_txn = produced
                if produced == kill_after_txns:
                    time.sleep(delay_s)
                    os.kill(proc.pid, signal.SIGKILL)
                    killed.set()
                    break
        proc.wait()
    if not killed.is_set():
        raise SystemExit(f"job exited (code {proc.returncode}) before kill point {kill_after_txns}; see {log}")
    return {"kill_after": kill_after_txns, "delay_ms": round(delay_s * 1000), "committed": committed,
            "open_txn": open_txn, "exit": proc.returncode}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("job")
    args = ap.parse_args()
    job = get_job(args.job)
    report = job.reports() / "CRASH_TEST.md"
    if not job.rust_ported:
        msg = not_ported_message(job)
        report.write_text(f"# Crash test: {job.name}\n\n**FAIL: {msg}**\n")
        print(f"FAIL: {msg}", file=sys.stderr)
        return 2

    t0 = time.time()
    mode = fresh_broker()
    clean_topic, crash_topic = f"{job.output_topic}.crashtest.clean", f"{job.output_topic}.crashtest.crash"
    create_topics([RAW_TOPIC, clean_topic, crash_topic])
    n_in = load_recorded()
    WORK.mkdir(exist_ok=True)
    print(f"[crash-test] loaded {n_in} records; clean run...", flush=True)
    run_rust(job, clean_topic, f"crash-{job.name}-clean", WORK / f"crash-{job.name}-clean.log")
    clean = Counter((r["key"], r["partition"], r["value"]) for r in normalise(read_topic(clean_topic), job))

    rng = random.Random(SEED)
    log = WORK / f"crash-{job.name}-crash.log"
    log.write_text("")
    group = f"crash-{job.name}-crash"
    kills = []
    for i in range(KILLS):
        point = rng.randint(2, 12)
        delay = rng.uniform(0.0, 0.2)
        k = crash_once(job, crash_topic, group, point, delay, log)
        kills.append(k)
        print(f"[crash-test] kill {i + 1}: SIGKILL in transaction {point} of this run "
              f"({k['committed']} committed before it)", flush=True)
    run_rust(job, crash_topic, group, WORK / f"crash-{job.name}-final.log")

    crashed_recs = normalise(read_topic(crash_topic), job)
    crashed = Counter((r["key"], r["partition"], r["value"]) for r in crashed_recs)
    uncommitted = len(read_topic(crash_topic, isolation="read_uncommitted"))
    duplicates = sum((crashed - clean).values())
    missing = sum((clean - crashed).values())
    ok = duplicates == 0 and missing == 0 and all(k["open_txn"] for k in kills)

    lines = [f"# Crash test: {job.name}", "", f"**Verdict: {'PASS' if ok else 'FAIL'}**", "",
             f"Input: {n_in} records on a fresh broker ({mode}). Seed {SEED}, {KILLS} kills, "
             f"{BATCH} input records per transaction, transactions held open {HOLD_MS} ms after producing.", "",
             "| Kill | Killed after producing transaction # (this run) | Delay after produce | "
             "Transactions committed in this run | Transaction open at kill |", "|---|---|---|---|---|"]
    for i, k in enumerate(kills, 1):
        lines.append(f"| {i} | {k['kill_after']} | {k['delay_ms']} ms | {k['committed']} | "
                     f"{'yes' if k['open_txn'] else 'no'} |")
    lines += ["", "## Result (read_committed consumers)", "", "| | Records |", "|---|---|",
              f"| Clean run output | {sum(clean.values())} |",
              f"| Crash run output | {sum(crashed.values())} |",
              f"| Duplicates (in crash run, not in clean run) | {duplicates} |",
              f"| Missing (in clean run, not in crash run) | {missing} |",
              f"| Crash-run records visible to a read_uncommitted consumer | {uncommitted} |", "",
              "The read_uncommitted count includes records from the aborted transactions: a consumer that "
              "does not set `isolation.level=read_committed` sees duplicates (see docs/consumers.md).", "",
              "## Spark comparison", "",
              "This is a property of the Rust port, not a parity requirement. Spark's Kafka sink is "
              "at-least-once: if a Spark micro-batch fails after writing some records, the batch is replayed "
              "from the checkpoint and those records are written again. The Rust job produces its output and "
              "commits its input offsets in one Kafka transaction (`send_offsets_to_transaction`), so a "
              "`read_committed` consumer sees each output record exactly once even across kill -9.", "",
              f"Total time: {time.time() - t0:.0f}s.", ""]
    report.write_text("\n".join(lines))
    print(f"[crash-test] {'PASS' if ok else 'FAIL'}: {duplicates} duplicates, {missing} missing -> {report}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
