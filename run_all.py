#!/usr/bin/env python3
"""One-command entry point: unit tests -> fault-injection verification ->
strategy comparison grid + report artifacts.

Usage:
    python3 run_all.py            # tests + 7 verification checks + 96 sims

The full grid takes only a few seconds (pure-stdlib discrete-event simulation).
All code is Python 3.11 standard library only; no third-party packages.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def main() -> int:
    steps: list[tuple[str, list[str]]] = [
        ("单元/场景测试 (unittest, 8 项)",
         [sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"]),
        ("故障注入验证 (cloudpool.verify, 7 项)",
         [sys.executable, "-m", "cloudpool.verify"]),
        ("策略对比实验 (cloudpool.experiments, 96 次仿真 + 报告)",
         [sys.executable, "-m", "cloudpool.experiments"]),
    ]
    failures: list[str] = []
    for title, cmd in steps:
        print("\n" + "=" * 78)
        print(f"STEP: {title}")
        print("=" * 78, flush=True)
        rc = subprocess.run(cmd, cwd=str(ROOT)).returncode
        if rc != 0:
            failures.append(f"{title} (exit {rc})")
            print(f"\n[run_all] STEP FAILED: {title}", file=sys.stderr)
            # The later steps still run? No: tests/verification failures are
            # the deliverable's own gate; stop on first failure.
            break

    print("\n" + "#" * 78)
    if failures:
        print("[run_all] RESULT: FAIL")
        for f in failures:
            print(f"  - {f}")
        return 1
    print("[run_all] RESULT: ALL STAGES PASSED")
    print("  - tests:        8/8")
    print("  - verify:       7/7")
    print("  - experiments:  96/96 runs correct; reports/ regenerated")
    print("  - artifacts:    reports/comparison.{csv,json,md}")
    print("                  reports/wait_cost.svg")
    print("                  reports/transition_timeline.svg")
    print("#" * 78)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
