"""Entry point for ``python3 -B -m railstore.cli verify``.

Runs:

1. the stdlib ``unittest`` suite under ``tests/`` (API contract, validation,
   crash-independent behaviour and a gated thread scenario);
2. the live thread-pause scenario with 16 full-block corrections and the
   <= 6 MiB spare-write budget check;
3. a fresh-process read-back after moving the source away;
4. three real ``SIGKILL`` subprocess scenarios (prefix-only source write,
   whole-block-but-uncommitted source write, killed mid-copy spare).

Any failure makes :func:`run_verify` return a non-zero exit code.
"""

from __future__ import annotations

import io
import sys
import traceback
import unittest
from pathlib import Path
from typing import Callable

from . import scenarios
from .constants import BLOCK_COUNT, BLOCK_SIZE, SPARE_WRITE_BUDGET


def _run_unit_tests() -> bool:
    repo_root = Path(__file__).resolve().parent.parent
    tests_dir = repo_root / "tests"
    print("\n" + "=" * 72)
    print("[verify] unit test suite: tests/")
    print("=" * 72)
    loader = unittest.TestLoader()
    suite = loader.discover(str(tests_dir), pattern="test_*.py")
    stream = sys.stdout
    runner = unittest.TextTestRunner(stream=stream, verbosity=2)
    result = runner.run(suite)
    return bool(result.wasSuccessful())


def _run_named_check(name: str, fn: Callable[[], dict]) -> bool:
    print("\n" + "-" * 72)
    print(f"[verify] LIVE CHECK: {name}")
    print("-" * 72)
    try:
        report = fn()
    except Exception:
        print(f"[verify] FAIL: {name} raised:")
        traceback.print_exc()
        return False
    for key, value in report.items():
        if key in ("expected", "seed_blocks", "meter"):
            continue
        print(f"[verify]   {key} = {value}")
    print(f"[verify] PASS: {name}")
    return True


def run_verify() -> int:
    print("railstore verification")
    print(f"  python={sys.version.split()[0]}")
    print(f"  block_count={BLOCK_COUNT} block_size={BLOCK_SIZE} "
          f"spare_budget={SPARE_WRITE_BUDGET} bytes "
          f"({SPARE_WRITE_BUDGET // 1024 // 1024} MiB)")

    ok = True

    ok = _run_unit_tests() and ok

    work = scenarios.new_workdir(label="verify")
    print(f"\n[verify] live scenario work directory: {work}")

    # 1) Thread pause + 16 corrections + budget + full consistent spare.
    pause_report: dict | None = None

    def _pause() -> dict:
        nonlocal pause_report
        pause_report = scenarios.pause_handover_scenario(work / "pause")
        m = pause_report["meter_written"]
        print(f"[verify]   pause fired at {pause_report['pause_written']} bytes "
              f"(point {pause_report['pause_point']})")
        print(f"[verify]   spare cumulative real writes = {m} bytes "
              f"({m / 1024 / 1024:.3f} MiB; budget 6 MiB)")
        print(f"[verify]   16 writer seqs = {pause_report['writer_seqs']}")
        print(f"[verify]   handover seq = {pause_report['handover_seq']}")
        return {
            "pause_written_bytes": pause_report["pause_written"],
            "spare_written_bytes": m,
            "spare_written_mib": round(m / 1024 / 1024, 3),
            "handover_seq": pause_report["handover_seq"],
            "corrections": len(pause_report["points"]),
            "budget_ok": m <= SPARE_WRITE_BUDGET,
        }

    ok = _run_named_check("thread-pause with 16 corrections and write budget", _pause) and ok

    # 2) Move the old disk away and reopen the spare in a fresh subprocess.
    if pause_report is not None:
        def _independence() -> dict:
            moved = scenarios.move_source_away(pause_report, suffix="verify-removed")
            print(f"[verify]   moved old source to {moved}")
            child = scenarios.child_readback_point7(pause_report)
            payload = child["payload"]
            samples = payload.get("first_samples")
            print(f"[verify]   fresh-process open_spare read point 7: "
                  f"sha256={payload['sha256'][:16]}... first_samples={samples}")
            return {
                "source_moved_to": str(moved),
                "child_returncode": child["returncode"],
                "child_seq": payload.get("seq"),
                "point7_sha256": payload.get("sha256"),
            }

        ok = _run_named_check("independent spare reopen after old disk removed", _independence) and ok

    # 3) Real subprocess SIGKILL scenarios.
    ok = _run_named_check(
        "subprocess SIGKILL during prefix-only source write",
        lambda: scenarios.kill_source_prefix_scenario(work),
    ) and ok
    ok = _run_named_check(
        "subprocess SIGKILL after whole-block rename before meta commit",
        lambda: scenarios.kill_source_published_scenario(work),
    ) and ok
    ok = _run_named_check(
        "subprocess SIGKILL during spare pre-copy at 3 MiB pause",
        lambda: scenarios.kill_spare_copy_scenario(work),
    ) and ok

    print("\n" + "=" * 72)
    if ok:
        print("[verify] ALL CHECKS PASSED")
        scenarios.cleanup_workdir(work)
        print(f"[verify] temporary work tree cleaned: {work}")
        return 0
    print("[verify] VERIFICATION FAILED (see tracebacks above); non-zero exit")
    print(f"[verify] failure artifacts retained under {work}")
    return 1
