"""Re-runnable verification/demo scenarios.

These are the *real* concurrency and crash scenarios required by the task:

* :func:`pause_handover_scenario` runs ``copy_to`` on a worker thread with a
  gate that blocks the pre-copy at >= 3 MiB spare writes; a second writer
  thread applies exactly 16 full-block corrections and reads them back before
  the gate is released; afterwards the spare must contain the complete
  post-correction image and the spare write meter must stay within 6 MiB.
* the ``kill_*_scenario`` helpers spawn a real child process running the
  ``railstore.cli crash-*`` entry, wait for the deterministic fault-ready
  marker, and SIGKILL it (``Popen.kill`` -> SIGKILL), then reopen disks and
  check the crash invariants.
* :func:`run_read_spare_child` reopens a spare in a fresh process after the
  source directory has been moved away.
"""

from __future__ import annotations

import hashlib
import os
import queue
import shutil
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Optional

from .atomic import WriteMeter, fixed_fill_blocks, make_pattern_block
from .constants import (
    BLOCK_COUNT,
    BLOCK_SIZE,
    FILL_SEED,
    MIN_SPARE_WRITE_PAUSE,
    SPARE_WRITE_BUDGET,
)
from .errors import NotReady
from .source import create, open_source
from .spare import open_spare

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_VERIFY_ROOT = Path.cwd() / ".verify-tmp"


def new_workdir(root: Path | str = DEFAULT_VERIFY_ROOT, label: str = "run") -> Path:
    path = Path(root) / f"{label}-{os.getpid()}-{uuid.uuid4().hex[:8]}"
    path.mkdir(parents=True, exist_ok=True)
    return path


# ---------------------------------------------------------------------------
# Thread-pause handover scenario
# ---------------------------------------------------------------------------

def pause_handover_scenario(
    workdir: Path | str,
    *,
    points: Optional[list[int]] = None,
    block_factory: Optional[Callable[[int, int, list[bytes]], bytes]] = None,
    seed: int = FILL_SEED,
    release_timeout: float = 30.0,
) -> dict[str, Any]:
    """Execute the gated pre-copy / 16-correction handover.

    Returns a report with paths, seq numbers, meter readings and the expected
    correction blocks so callers (verify/demo/tests) can assert.
    """
    work = Path(workdir)
    work.mkdir(parents=True, exist_ok=True)
    source_path = work / "source"
    spare_path = work / "spare"

    if points is None:
        # Points 0..15 are all copied in the first pass before the 3 MiB
        # pause (the gate fires after points 0..47), so every correction here
        # exercises the promote reconciliation overwrite path.  Point 7 is the
        # station's famous late correction.
        points = list(range(16))

    seed_blocks = fixed_fill_blocks(seed)
    src = create(source_path, seed_blocks)

    meter = WriteMeter()
    reached = threading.Event()
    release = threading.Event()
    gate_info: dict[str, int] = {}

    def gate(written: int, point: int) -> None:
        gate_info["written"] = written
        gate_info["point"] = point
        reached.set()
        if not release.wait(timeout=release_timeout):
            raise TimeoutError("pre-copy gate was not released within timeout")

    copy_result: dict[str, Any] = {}

    def copy_worker() -> None:
        try:
            copy_result["seq"] = src.copy_to(spare_path, gate=gate, meter=meter)
        except BaseException as exc:  # propagated to the waiter
            copy_result["error"] = exc

    copy_thread = threading.Thread(target=copy_worker, name="railstore-precopy", daemon=True)
    copy_thread.start()

    if not reached.wait(timeout=20.0):
        raise RuntimeError("pre-copy never reached the 3 MiB pause gate")
    if gate_info.get("written", 0) < MIN_SPARE_WRITE_PAUSE:
        raise AssertionError(f"gate fired at only {gate_info.get('written')} bytes")
    if gate_info["written"] - MIN_SPARE_WRITE_PAUSE >= BLOCK_SIZE:
        raise AssertionError(f"gate overshot threshold by a full block: {gate_info}")

    # While the handover is in progress the spare must only say NotReady.
    try:
        open_spare(spare_path)
    except NotReady:
        pass
    else:
        raise AssertionError("open_spare returned a disk before COMMIT was published")

    expected: dict[int, bytes] = {}
    writer_report: dict[str, Any] = {"seqs": [], "read_points": [], "error": None}

    def writer_worker() -> None:
        try:
            for index, point in enumerate(points):
                if block_factory is not None:
                    block = block_factory(point, index, seed_blocks)
                else:
                    block = make_pattern_block(point, tag=index + 1)
                expected[point] = block
                seq = src.put(point, block)
                writer_report["seqs"].append(seq)
                read_back = src.read(point)
                if read_back != block:
                    raise AssertionError(f"writer read-back mismatch at point {point}")
                writer_report["read_points"].append(point)
        except BaseException as exc:  # surfaced by the joining thread
            writer_report["error"] = exc

    writer_thread = threading.Thread(target=writer_worker, name="railstore-writer", daemon=True)
    writer_thread.start()
    writer_thread.join(timeout=30.0)
    if writer_thread.is_alive():
        raise RuntimeError("correction writer thread did not finish in time")
    if writer_report["error"] is not None:
        raise writer_report["error"]
    if writer_report["seqs"] != list(range(1, len(points) + 1)):
        raise AssertionError(f"correction seq numbers not consecutive from 1: {writer_report['seqs']}")
    if len(writer_report["read_points"]) != len(points):
        raise AssertionError("not all 16 corrections were read back")

    # Release the paused pre-copy only AFTER the writer completed everything.
    release.set()
    copy_thread.join(timeout=30.0)
    if copy_thread.is_alive():
        raise RuntimeError("pre-copy thread did not finish after gate release")
    if "error" in copy_result:
        raise copy_result["error"]

    handover_seq = int(copy_result["seq"])
    if handover_seq != len(points):
        raise AssertionError(f"handover seq {handover_seq} != correction count {len(points)}")

    if meter.written > SPARE_WRITE_BUDGET:
        raise AssertionError(
            f"spare cumulative writes {meter.written} ({meter.written / 1024 / 1024:.3f} MiB) "
            f"exceed budget {SPARE_WRITE_BUDGET} ({SPARE_WRITE_BUDGET / 1024 / 1024:.0f} MiB)"
        )

    # Independent in-process reopen of the committed spare.
    spare = open_spare(spare_path)
    if spare.seq != len(points):
        raise AssertionError(f"spare seq {spare.seq} != {len(points)}")
    for point in points:
        if spare.read(point) != expected[point]:
            raise AssertionError(f"handover spare point {point} does not contain the corrected block")
    for point in range(BLOCK_COUNT):
        if point in expected:
            continue
        if spare.read(point) != seed_blocks[point]:
            raise AssertionError(f"uncorrected point {point} changed during handover")

    return {
        "work": work,
        "source": source_path,
        "spare": spare_path,
        "points": list(points),
        "expected": expected,
        "seed_blocks": seed_blocks,
        "handover_seq": handover_seq,
        "pause_written": gate_info["written"],
        "pause_point": gate_info["point"],
        "meter_written": meter.written,
        "meter": meter,
        "writer_seqs": writer_report["seqs"],
    }


# ---------------------------------------------------------------------------
# Subprocess force-kill machinery
# ---------------------------------------------------------------------------

def _child_env(fault: Optional[dict[str, str]] = None) -> dict[str, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    env["PYTHONUNBUFFERED"] = "1"
    if fault:
        env.update(fault)
    return env


def start_cli_child(args: list[str], fault: Optional[dict[str, str]] = None) -> subprocess.Popen:
    cmd = [sys.executable, "-B", "-m", "railstore.cli", *args]
    return subprocess.Popen(
        cmd,
        cwd=str(REPO_ROOT),
        env=_child_env(fault),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def wait_fault_ready(proc: subprocess.Popen, timeout: float = 30.0) -> tuple[str, list[str]]:
    """Read child stdout until a RAILSTORE_FAULT_READY line appears."""
    lines: list[str] = []
    queue_: queue.Queue[Optional[str]] = queue.Queue()

    def _reader() -> None:
        assert proc.stdout is not None
        for line in proc.stdout:
            queue_.put(line.rstrip("\n"))
        queue_.put(None)

    reader = threading.Thread(target=_reader, name="railstore-child-reader", daemon=True)
    reader.start()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        remaining = max(0.1, deadline - time.monotonic())
        try:
            line = queue_.get(timeout=min(2.0, remaining))
        except queue.Empty:
            if proc.poll() is not None:
                break
            continue
        if line is None:
            break
        lines.append(line)
        if line.startswith("RAILSTORE_FAULT_READY"):
            return line, lines
    stderr = ""
    try:
        if proc.stderr is not None:
            stderr = proc.stderr.read()
    except Exception:  # pragma: no cover
        pass
    raise RuntimeError(f"child never signalled fault-ready. stdout={lines!r} stderr={stderr[-2000:]}")


def force_kill(proc: subprocess.Popen) -> int:
    """SIGKILL the child and reap it; return the negative signal exit code."""
    proc.kill()  # POSIX: SIGKILL
    return proc.wait(timeout=20)


def run_read_spare_child(
    spare: Path | str,
    point: int = 7,
    *,
    all_points: bool = False,
    timeout: float = 30.0,
) -> subprocess.CompletedProcess:
    args = ["read-spare", "--spare", str(spare)]
    if all_points:
        args.append("--all")
    else:
        args += ["--point", str(point)]
    cmd = [sys.executable, "-B", "-m", "railstore.cli", *args]
    return subprocess.run(
        cmd,
        cwd=str(REPO_ROOT),
        env=_child_env(),
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def kill_source_prefix_scenario(workdir: Path | str) -> dict[str, Any]:
    """Kill a child while a put has persisted only a 4 KiB block prefix."""
    work = Path(workdir) / "kill-source-prefix"
    work.mkdir(parents=True, exist_ok=True)
    source_path = work / "source"
    seed_blocks = fixed_fill_blocks(FILL_SEED)
    src = create(source_path, seed_blocks)

    acks = {0: make_pattern_block(0, tag=101), 1: make_pattern_block(1, tag=102),
            2: make_pattern_block(2, tag=103)}
    ack_seqs = [src.put(point, block) for point, block in acks.items()]
    assert ack_seqs == [1, 2, 3]

    new_point7 = make_pattern_block(7, tag=777)
    proc = start_cli_child(
        ["crash-put", "--source", str(source_path), "--point", "7", "--tag", "777"],
        fault={"RAILSTORE_FAULT": "put_prefix", "RAILSTORE_FAULT_PREFIX": "4096"},
    )
    ready, _lines = wait_fault_ready(proc)
    if "put_prefix" not in ready:
        raise AssertionError(f"unexpected ready marker: {ready!r}")

    blocks_dir = source_path / "blocks"
    leftover_temps = list(blocks_dir.glob(".*.tmp"))
    prefix_sizes = sorted(t.stat().st_size for t in leftover_temps)
    if not any(size == 4096 for size in prefix_sizes):
        raise AssertionError(f"expected a 4096-byte prefix temp, found sizes {prefix_sizes}")

    rc = force_kill(proc)
    if rc != -9:
        raise AssertionError(f"child exit code after SIGKILL was {rc}, expected -9")

    # Reopen the old disk in this verify process (a fresh opener).
    reopened = open_source(source_path)
    seq_on_reopen = reopened.seq
    if seq_on_reopen != 3:
        raise AssertionError(f"acknowledged seq after crash = {seq_on_reopen}, expected 3")
    for point, block in acks.items():
        if reopened.read(point) != block:
            raise AssertionError(f"acknowledged correction point {point} not retained")
    if reopened.read(7) != seed_blocks[7]:
        raise AssertionError("prefix-only unacknowledged put changed the committed point-7 block")

    seq4 = reopened.put(7, new_point7)
    if seq4 != 4:
        raise AssertionError(f"post-crash put returned {seq4}, expected continuation 4")
    if reopened.read(7) != new_point7:
        raise AssertionError("post-crash correction readback failed")

    return {
        "name": "source-prefix-kill",
        "ready": ready,
        "exit_code": rc,
        "prefix_sizes": prefix_sizes,
        "seq_on_reopen": seq_on_reopen,
        "put_after_reopen_seq": seq4,
    }


def kill_source_published_scenario(workdir: Path | str) -> dict[str, Any]:
    """Kill after the new block is renamed into place but before meta commit."""
    work = Path(workdir) / "kill-source-published"
    work.mkdir(parents=True, exist_ok=True)
    source_path = work / "source"
    seed_blocks = fixed_fill_blocks(FILL_SEED)
    src = create(source_path, seed_blocks)

    acks = {0: make_pattern_block(0, tag=201), 1: make_pattern_block(1, tag=202),
            2: make_pattern_block(2, tag=203)}
    assert [src.put(point, block) for point, block in acks.items()] == [1, 2, 3]

    new_point7 = make_pattern_block(7, tag=888)
    proc = start_cli_child(
        ["crash-put", "--source", str(source_path), "--point", "7", "--tag", "888"],
        fault={"RAILSTORE_FAULT": "put_published"},
    )
    ready, _lines = wait_fault_ready(proc)
    if "put_published" not in ready:
        raise AssertionError(f"unexpected ready marker: {ready!r}")
    rc = force_kill(proc)
    if rc != -9:
        raise AssertionError(f"child exit code after SIGKILL was {rc}, expected -9")

    reopened = open_source(source_path)
    seq_on_reopen = reopened.seq
    if seq_on_reopen != 3:
        raise AssertionError(f"acknowledged seq after crash = {seq_on_reopen}, expected 3")
    for point, block in acks.items():
        if reopened.read(point) != block:
            raise AssertionError(f"acknowledged correction point {point} not retained")
    # Unacknowledged correction is allowed to be a complete whole block.
    if reopened.read(7) != new_point7:
        raise AssertionError("published-but-unacknowledged whole block was not observed")

    seq4 = reopened.put(8, make_pattern_block(8, tag=889))
    if seq4 != 4:
        raise AssertionError(f"post-crash put returned {seq4}, expected 4")
    return {
        "name": "source-published-kill",
        "ready": ready,
        "exit_code": rc,
        "seq_on_reopen": seq_on_reopen,
        "put_after_reopen_seq": seq4,
    }


def kill_spare_copy_scenario(workdir: Path | str) -> dict[str, Any]:
    """SIGKILL a child mid-pre-copy (at the 3 MiB gate); spare must be NotReady."""
    work = Path(workdir) / "kill-spare-copy"
    work.mkdir(parents=True, exist_ok=True)
    source_path = work / "source"
    spare_path = work / "spare"
    spare_ok = work / "spare-ok"
    seed_blocks = fixed_fill_blocks(FILL_SEED)
    src = create(source_path, seed_blocks)

    proc = start_cli_child(
        ["crash-copy", "--source", str(source_path), "--spare", str(spare_path)],
        fault={"RAILSTORE_FAULT": "copy_pause"},
    )
    ready, _lines = wait_fault_ready(proc)
    if "copy_pause" not in ready:
        raise AssertionError(f"unexpected ready marker: {ready!r}")
    rc = force_kill(proc)
    if rc != -9:
        raise AssertionError(f"child exit code after SIGKILL was {rc}, expected -9")

    if (spare_path / "COMMIT").exists():
        raise AssertionError("COMMIT marker exists after killed pre-copy")
    try:
        open_spare(spare_path)
    except NotReady:
        pass
    else:
        raise AssertionError("killed spare opened as ready without COMMIT")

    staged = sorted((spare_path / "stage" / "blocks").glob("*.blk"))
    if len(staged) != 48:
        raise AssertionError(f"expected 48 staged blocks at 3 MiB pause, found {len(staged)}")
    if any(p.stat().st_size != BLOCK_SIZE for p in staged):
        raise AssertionError("a staged block is not a complete 64 KiB block")

    # The crashed spare stays NotReady; a fresh handover to a new spare works.
    seq = src.copy_to(spare_ok)
    if seq != 0:
        raise AssertionError(f"no corrections existed; fresh handover seq should be 0, got {seq}")
    good = open_spare(spare_ok)
    if good.seq != 0 or good.read(0) != seed_blocks[0] or good.read(63) != seed_blocks[63]:
        raise AssertionError("fresh spare handover after crash did not read the seed image")
    try:
        open_spare(spare_path)
    except NotReady:
        pass
    else:
        raise AssertionError("crashed spare became ready after a separate successful handover")

    return {
        "name": "spare-copy-kill",
        "ready": ready,
        "exit_code": rc,
        "staged_blocks": len(staged),
        "fresh_handover_seq": seq,
    }


def move_source_away(report: dict[str, Any], suffix: str = "removed") -> Path:
    """Rename the report's source directory to prove spare independence."""
    source = Path(report["source"])
    moved = source.parent / f"{source.name}.{suffix}-{uuid.uuid4().hex[:6]}"
    os.rename(source, moved)
    report["source_moved_to"] = moved
    return moved


def child_readback_point7(report: dict[str, Any]) -> dict[str, Any]:
    """Fresh-process ``read-spare`` of point 7 after the source was moved."""
    expected7 = report["expected"][7]
    proc = run_read_spare_child(report["spare"], point=7)
    if proc.returncode != 0:
        raise AssertionError(
            f"read-spare child failed rc={proc.returncode}\nstdout={proc.stdout}\nstderr={proc.stderr}"
        )
    marker_line = next(
        (line for line in proc.stdout.splitlines() if line.startswith("RAILSTORE_SPARE_READ ")),
        None,
    )
    if marker_line is None:
        raise AssertionError(f"read-spare child printed no marker: {proc.stdout!r}")
    import json

    payload = json.loads(marker_line.removeprefix("RAILSTORE_SPARE_READ ").strip())
    if payload.get("sha256") != _sha256(expected7):
        raise AssertionError("fresh-process spare read of point 7 differs from handover image")
    if payload.get("seq") != report["handover_seq"]:
        raise AssertionError("child reported unexpected handover seq")
    return {"returncode": proc.returncode, "payload": payload, "stdout": proc.stdout.strip()}


def cleanup_workdir(path: Path | str) -> None:
    shutil.rmtree(path, ignore_errors=True)
