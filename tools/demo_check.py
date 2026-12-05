#!/usr/bin/env python3
"""make demo-check JOB=<job>: parity, crash test and privacy diff, summarised in reports/<job>/EVIDENCE.md."""
from __future__ import annotations

import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from tools.jobs import ROOT, get_job, not_ported_message  # noqa: E402

STEPS = [("Replay parity", "tools/parity/run.py", "PARITY_REPORT.md"),
         ("Crash test (Rust only)", "tools/crash_test/run.py", "CRASH_TEST.md"),
         ("Privacy diff", "tools/privacy/run.py", "PRIVACY_DIFF.md")]


def main() -> int:
    job = get_job(sys.argv[1] if len(sys.argv) > 1 else None)
    out = job.reports()
    if not job.rust_ported:
        print(f"FAIL: {not_ported_message(job)}", file=sys.stderr)
        (out / "EVIDENCE.md").write_text(f"# Evidence: {job.name}\n\n**FAIL: {not_ported_message(job)}**\n")
        return 2
    t0 = time.time()
    results = []
    for name, script, report in STEPS:
        print(f"\n=== {name} ===", flush=True)
        s = time.time()
        rc = subprocess.run([sys.executable, str(ROOT / script), job.name], cwd=ROOT).returncode
        results.append((name, rc, time.time() - s, report))
    total = time.time() - t0
    ok = all(rc == 0 for _, rc, _, _ in results)
    sha = subprocess.run(["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True,
                         text=True).stdout.strip() or "unknown"
    lines = [f"# Evidence: {job.name}", "", f"**Verdict: {'PASS' if ok else 'FAIL'}** "
             f"(`make demo-check JOB={job.name}` at commit `{sha}`, {total:.0f}s)", "",
             "| Check | Result | Time | Report |", "|---|---|---|---|"]
    for name, rc, dt, report in results:
        lines.append(f"| {name} | {'PASS' if rc == 0 else f'FAIL (exit {rc})'} | {dt:.0f}s | [{report}]({report}) |")
    lines.append("")
    for _, _, _, report in results:
        p = out / report
        if p.exists():
            body = p.read_text().split("\n", 1)[1] if "\n" in p.read_text() else ""
            lines += [f"## {report}", "", body.replace("\n## ", "\n### "), ""]
    (out / "EVIDENCE.md").write_text("\n".join(lines))
    print(f"\n[demo-check] {'PASS' if ok else 'FAIL'} in {total:.0f}s -> {out / 'EVIDENCE.md'}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
