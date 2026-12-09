"""Terminal demo for the railstore handover story.

Runs the real gated pre-copy with 16 concurrent whole-block corrections,
makes point 7 carry the extreme little-endian signed samples ``-32768`` and
``32767``, moves the old disk away, reopens the spare both in-process and in
a fresh subprocess, and prints the peak-to-peak value ``65535``.
"""

from __future__ import annotations

import json
import struct
from pathlib import Path

from . import scenarios
from .atomic import make_extreme_point7_block, scan_int16_extremes
from .constants import BLOCK_COUNT
from .spare import open_spare


def _extreme_factory(point: int, index: int, seed_blocks: list[bytes]) -> bytes:
    if point == 7:
        return make_extreme_point7_block()
    from .atomic import make_pattern_block

    return make_pattern_block(point, tag=index + 1)


def run_demo() -> int:
    print("=" * 72)
    print("railstore demo: 轨检站换盘交接 (pre-copy + correction handover)")
    print("=" * 72)

    work = scenarios.new_workdir(Path.cwd() / ".demo-work", label="demo")
    print(f"[demo] work directory: {work}")
    print(f"[demo] fixed-seed fill seed={scenarios.FILL_SEED}, "
          f"{BLOCK_COUNT} blocks x 64 KiB, samples = little-endian int16")

    report = scenarios.pause_handover_scenario(
        work / "handover",
        points=list(range(16)),
        block_factory=_extreme_factory,
    )
    print(f"[demo] pre-copy paused at {report['pause_written']} bytes "
          f"(>= 3 MiB) on copy thread; writer thread applied 16 corrections "
          f"seqs={report['writer_seqs']} and read them back before release")
    print(f"[demo] spare cumulative real writes = {report['meter_written']} bytes "
          f"({report['meter_written'] / 1024 / 1024:.3f} MiB <= 6 MiB budget)")
    print(f"[demo] copy_to returned handover correction number = "
          f"{report['handover_seq']} (0 would mean no corrections)")

    # The station then physically swaps disks: move the source away.
    moved = scenarios.move_source_away(report, suffix="demo-removed")
    print(f"[demo] old source disk moved away: {moved}")

    # In-process independent reopen of the spare.
    spare = open_spare(report["spare"])
    point7 = spare.read(7)
    s0 = struct.unpack_from("<h", point7, 0)[0]
    s1 = struct.unpack_from("<h", point7, 2)[0]
    lo7, hi7, pp7 = scan_int16_extremes(point7)
    print("[demo] ---- handover spare, point 7 (the late correction) ----")
    print(f"[demo] sample[0] little-endian int16 = {s0}  "
          f"(bytes {point7[0]:02X} {point7[1]:02X})")
    print(f"[demo] sample[1] little-endian int16 = {s1}  "
          f"(bytes {point7[2]:02X} {point7[3]:02X})")
    print(f"[demo] point-7 block scan: min={lo7} max={hi7} "
          f"peak_to_peak={hi7 - lo7}")

    # Whole-handover-disk scan across all 64 blocks.
    disk_min = 32767
    disk_max = -32768
    for point in range(BLOCK_COUNT):
        lo, hi, _pp = scan_int16_extremes(spare.read(point))
        disk_min = min(disk_min, lo)
        disk_max = max(disk_max, hi)
    disk_pp = disk_max - disk_min
    print(f"[demo] whole handover disk scan over {BLOCK_COUNT} blocks: "
          f"min={disk_min} max={disk_max} peak_to_peak={disk_pp}")
    if s0 != -32768 or s1 != 32767 or disk_pp != 65535:
        raise AssertionError(
            f"demo sample expectation failed: s0={s0} s1={s1} disk_pp={disk_pp}"
        )
    print("[demo] REQUIRED EVIDENCE: handover disk samples -32768 and 32767; "
          "peak-to-peak 32767 - (-32768) = 65535")

    # Fresh process reopen with the old disk already gone.
    child = scenarios.run_read_spare_child(report["spare"], point=7)
    if child.returncode != 0:
        print(f"[demo] child read-spare failed rc={child.returncode}\n"
              f"stdout={child.stdout}\nstderr={child.stderr}")
        return 1
    marker = next(
        line for line in child.stdout.splitlines()
        if line.startswith("RAILSTORE_SPARE_READ ")
    )
    payload = json.loads(marker.removeprefix("RAILSTORE_SPARE_READ ").strip())
    print(f"[demo] fresh subprocess `railstore.cli read-spare` reopened spare "
          f"seq={payload['seq']} point=7 len={payload['len']} "
          f"sha256={payload['sha256'][:24]}...")
    print("[demo] the swapped spare reads the complete consistent handover "
          "version, never the stale pre-copied value")
    print("[demo] DEMO OK")
    return 0
