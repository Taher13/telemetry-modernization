"""make demo-check JOB=<job>: parity, crash test and privacy diff, summarised in reports/<job>/EVIDENCE.md."""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time

from tools.common import ROOT, get_job, load_env

CHECKS = [
    ("parity", "Replay parity (Spark vs Rust output)", "PARITY_REPORT.md"),
    ("crash_test", "Crash test (kill -9 with open transactions, Rust only)", "CRASH_TEST.md"),
    ("privacy", "Privacy diff (manifests + output scan)", "PRIVACY_DIFF.md"),
]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--job", required=True)
    args = ap.parse_args()
    load_env()
    job = get_job(args.job)
    job.report_dir.mkdir(parents=True, exist_ok=True)
    for check, _, _ in CHECKS:
        (job.report_dir / f"{check}.result.json").unlink(missing_ok=True)

    t0 = time.time()
    results = []
    for check, title, report in CHECKS:
        start = time.time()
        rc = subprocess.run([sys.executable, "-m", f"tools.{check}", "--job", job.name], cwd=ROOT).returncode
        res_path = job.report_dir / f"{check}.result.json"
        res = json.loads(res_path.read_text()) if res_path.exists() else {"passed": False, "reason": "no result written"}
        results.append((check, title, report, rc == 0 and res.get("passed", False), res, time.time() - start))

    def detail(check, res):
        if res.get("reason"):
            return res["reason"]
        if check == "parity":
            return (f"{res['differences']} differences; {res['spark_records']} Spark vs {res['rust_records']} Rust "
                    f"records from {res['input_records']} input records")
        if check == "crash_test":
            return (f"{len(res['kills'])} kills; {res['duplicates']} duplicates, {res['missing']} missing "
                    f"({res['crash_records']} vs {res['clean_records']} records)")
        return "; ".join(res.get("failures") or []) or "no new personal data, no raw VIN or precise coordinate"

    passed = all(r[3] for r in results)
    total = time.time() - t0
    lines = [
        f"# Evidence: {job.name}", "",
        f"**Overall: {'PASS' if passed else 'FAIL'}** (`make demo-check JOB={job.name}`, {total:.0f} s)", "",
        "| Check | Result | Details | Time | Report |", "|---|---|---|---|---|",
        *[f"| {title} | {'PASS' if ok else 'FAIL'} | {detail(check, res)} | {secs:.0f} s | `reports/{job.name}/{rep}` |"
          for check, title, rep, ok, res, secs in results], "",
        "Parity proves the port reproduces Spark's output on the recorded replay. The crash test proves the "
        "exactly-once guarantee that the Rust version adds (Spark's Kafka sink is at-least-once). The privacy diff "
        "proves the port reads and writes no new personal data.", "",
    ]
    (job.report_dir / "EVIDENCE.md").write_text("\n".join(lines))
    print("\n".join(lines))
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
