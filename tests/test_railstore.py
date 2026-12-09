"""Contract and resilience tests for the railstore library.

Run from the repository root:

    python3 -B -m unittest discover -s tests -v

The heavier thread-pause / SIGKILL verification is driven by
``python3 -B -m railstore.cli verify`` (see railstore/verify.py).
"""

from __future__ import annotations

import os
import shutil
import struct
import sys
import tempfile
import threading
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import railstore
from railstore import (
    BLOCK_COUNT,
    BLOCK_SIZE,
    FILL_SEED,
    NotReady,
    create,
    fixed_fill_blocks,
    open_source,
    open_spare,
)
from railstore.atomic import make_extreme_point7_block, make_pattern_block
from railstore import scenarios


class RailstoreTestBase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="railstore-test-"))
        self.blocks = fixed_fill_blocks(FILL_SEED)
        self.assertEqual(len(self.blocks), BLOCK_COUNT)
        self.assertTrue(all(len(b) == BLOCK_SIZE for b in self.blocks))

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def source_path(self, name: str = "source") -> Path:
        return self.tmp / name

    def spare_path(self, name: str = "spare") -> Path:
        return self.tmp / name

    def create_source(self, name: str = "source", blocks=None):
        return create(self.source_path(name), self.blocks if blocks is None else blocks)


class TestCreateAndRead(RailstoreTestBase):
    def test_create_with_fixed_seed_blocks_and_read_original_bytes(self) -> None:
        src = self.create_source()
        self.assertEqual(src.seq, 0)
        for point in range(BLOCK_COUNT):
            self.assertEqual(src.read(point), self.blocks[point])

    def test_create_accepts_block_count_int_and_none_with_canonical_fill(self) -> None:
        src_int = create(self.tmp / "by-int", BLOCK_COUNT)
        src_none = create(self.tmp / "by-none")
        canonical = fixed_fill_blocks(FILL_SEED)
        for p in range(BLOCK_COUNT):
            self.assertEqual(src_int.read(p), canonical[p])
            self.assertEqual(src_none.read(p), canonical[p])

    def test_fixed_seed_is_reproducible(self) -> None:
        self.assertEqual(fixed_fill_blocks(1234), fixed_fill_blocks(1234))
        self.assertNotEqual(fixed_fill_blocks(1234)[0], fixed_fill_blocks(1235)[0])

    def test_read_returns_exact_64kib_with_binary_content(self) -> None:
        payload = bytes((i * 37 + 1) & 0xFF for i in range(BLOCK_SIZE))
        src = create(self.tmp / "binary", [payload if p == 3 else self.blocks[p]
                                            for p in range(BLOCK_COUNT)])
        got = src.read(3)
        self.assertEqual(len(got), BLOCK_SIZE)
        self.assertEqual(got, payload)

    def test_samples_are_little_endian_signed16(self) -> None:
        block = bytearray(BLOCK_SIZE)
        struct.pack_into("<h", block, 0, -32768)
        struct.pack_into("<h", block, 2, 32767)
        src = create(self.tmp / "samples", [bytes(block) if p == 7 else self.blocks[p]
                                             for p in range(BLOCK_COUNT)])
        data = src.read(7)
        self.assertEqual(struct.unpack_from("<h", data, 0)[0], -32768)
        self.assertEqual(struct.unpack_from("<h", data, 2)[0], 32767)
        # Wire bytes are little-endian: -32768 -> 00 80, 32767 -> ff 7f.
        self.assertEqual(data[0:4], b"\x00\x80\xff\x7f")


class TestPutNumberingAndPersistence(RailstoreTestBase):
    def test_put_returns_consecutive_seq_from_one(self) -> None:
        src = self.create_source()
        for i, point in enumerate([7, 0, 63, 12, 31]):
            block = make_pattern_block(point, tag=i + 1)
            seq = src.put(point, block)
            self.assertEqual(seq, i + 1)
            self.assertEqual(src.read(point), block)
        self.assertEqual(src.seq, 5)

    def test_reopen_retains_acknowledged_corrections_and_continues_seq(self) -> None:
        src = self.create_source()
        b0 = make_pattern_block(0, 1)
        b7 = make_pattern_block(7, 2)
        self.assertEqual(src.put(0, b0), 1)
        self.assertEqual(src.put(7, b7), 2)

        reopened = open_source(self.source_path())
        self.assertEqual(reopened.seq, 2)
        self.assertEqual(reopened.read(0), b0)
        self.assertEqual(reopened.read(7), b7)
        b9 = make_pattern_block(9, 3)
        self.assertEqual(reopened.put(9, b9), 3)
        self.assertEqual(open_source(self.source_path()).read(9), b9)

    def test_failed_put_does_not_mutate(self) -> None:
        src = self.create_source()
        good = make_pattern_block(7, 1)
        self.assertEqual(src.put(7, good), 1)
        before_meta = (self.source_path() / "railstore.json").read_bytes()
        with self.assertRaises(ValueError):
            src.put(7, b"too-short")
        with self.assertRaises(ValueError):
            src.put(64, make_pattern_block(0))
        with self.assertRaises(ValueError):
            src.put(-1, make_pattern_block(0))
        with self.assertRaises(ValueError):
            src.put("7", make_pattern_block(0))
        self.assertEqual(src.read(7), good)
        self.assertEqual(src.seq, 1)
        self.assertEqual((self.source_path() / "railstore.json").read_bytes(), before_meta)
        # A valid next correction still gets the consecutive number 2.
        self.assertEqual(src.put(0, make_pattern_block(0, 2)), 2)


class TestValidation(RailstoreTestBase):
    def test_create_wrong_block_count_raises_value_error(self) -> None:
        with self.assertRaises(ValueError):
            create(self.tmp / "too-few", self.blocks[:63])
        with self.assertRaises(ValueError):
            create(self.tmp / "too-many", self.blocks + [self.blocks[0]])
        with self.assertRaises(ValueError):
            create(self.tmp / "count-4", 4)
        # Invalid input must not create the target directory.
        self.assertFalse((self.tmp / "too-few").exists())

    def test_create_wrong_block_length_raises_value_error(self) -> None:
        bad = [b"x" * (BLOCK_SIZE - 1) if p == 0 else self.blocks[p] for p in range(BLOCK_COUNT)]
        with self.assertRaises(ValueError):
            create(self.tmp / "short", bad)
        bad2 = [b"x" * (BLOCK_SIZE + 1) if p == 63 else self.blocks[p] for p in range(BLOCK_COUNT)]
        with self.assertRaises(ValueError):
            create(self.tmp / "long", bad2)

    def test_create_rejects_non_bytes_blocks(self) -> None:
        bad = [object() if p == 0 else self.blocks[p] for p in range(BLOCK_COUNT)]
        with self.assertRaises(ValueError):
            create(self.tmp / "objects", bad)
        with self.assertRaises(ValueError):
            create(self.tmp / "strblock", ["not-a-block"] + self.blocks[1:])

    def test_create_nonempty_target_raises_value_error(self) -> None:
        target = self.tmp / "nonempty"
        target.mkdir()
        (target / "leftover").write_bytes(b"x")
        with self.assertRaises(ValueError):
            create(target, self.blocks)
        # Existing data untouched.
        self.assertEqual((target / "leftover").read_bytes(), b"x")

    def test_create_target_is_file_raises_value_error(self) -> None:
        target = self.tmp / "afile"
        target.write_bytes(b"x")
        with self.assertRaises(ValueError):
            create(target, self.blocks)

    def test_put_validation(self) -> None:
        src = self.create_source()
        for bad_point in (-1, 64, 100, 1.0, "0", None):
            with self.assertRaises(ValueError):
                src.put(bad_point, make_pattern_block(0))  # type: ignore[arg-type]
        for bad_block in (b"", b"x" * 65535, b"x" * 65537, "x" * 65536, 12345):
            with self.assertRaises(ValueError):
                src.put(0, bad_block)  # type: ignore[arg-type]
        self.assertEqual(src.seq, 0)

    def test_read_validation(self) -> None:
        src = self.create_source()
        with self.assertRaises(ValueError):
            src.read(-1)
        with self.assertRaises(ValueError):
            src.read(64)

    def test_copy_to_nonempty_spare_raises_value_error(self) -> None:
        src = self.create_source()
        spare = self.spare_path()
        spare.mkdir()
        (spare / "junk").write_bytes(b"junk")
        with self.assertRaises(ValueError):
            src.copy_to(spare)
        self.assertTrue((spare / "junk").exists())
        # Source unchanged and still at seq 0.
        self.assertEqual(src.seq, 0)
        self.assertEqual(src.read(0), self.blocks[0])


class TestSpareNotReadyAndHandover(RailstoreTestBase):
    def test_open_spare_before_handover_raises_not_ready(self) -> None:
        # Missing path.
        with self.assertRaises(NotReady):
            open_spare(self.spare_path("never"))
        # Empty directory.
        empty = self.spare_path("empty"); empty.mkdir()
        with self.assertRaises(NotReady):
            open_spare(empty)

    def test_no_corrections_handover_returns_zero_and_spare_matches(self) -> None:
        src = self.create_source()
        spare = self.spare_path()
        seq = src.copy_to(spare)
        self.assertEqual(seq, 0)
        spare_disk = open_spare(spare)
        self.assertEqual(spare_disk.seq, 0)
        for p in range(BLOCK_COUNT):
            self.assertEqual(spare_disk.read(p), self.blocks[p])
        # Reopening again works (confirmed handover is durable).
        self.assertEqual(open_spare(spare).read(63), self.blocks[63])

    def test_handover_after_corrections_captures_them(self) -> None:
        src = self.create_source()
        corrections = {3: make_pattern_block(3, 1), 7: make_extreme_point7_block(),
                        63: make_pattern_block(63, 2)}
        for p, b in corrections.items():
            src.put(p, b)
        seq = src.copy_to(self.spare_path())
        self.assertEqual(seq, 3)
        spare = open_spare(self.spare_path())
        self.assertEqual(spare.seq, 3)
        for p, b in corrections.items():
            self.assertEqual(spare.read(p), b)
        for p in range(BLOCK_COUNT):
            if p in corrections:
                continue
            self.assertEqual(spare.read(p), self.blocks[p])

    def test_spare_is_self_contained_after_source_removed(self) -> None:
        src = self.create_source()
        b7 = make_extreme_point7_block()
        src.put(7, b7)
        spare = self.spare_path()
        self.assertEqual(src.copy_to(spare), 1)
        shutil.rmtree(self.source_path())
        spare_disk = open_spare(spare)  # fresh open with source gone
        self.assertEqual(spare_disk.read(7), b7)

    def test_not_ready_is_not_value_error(self) -> None:
        # State errors must be distinguishable from bad-argument ValueErrors.
        self.assertFalse(issubclass(NotReady, ValueError))


class TestGatedConcurrencyScenario(unittest.TestCase):
    """The in-process core of the verify thread-pause requirement."""

    def test_pause_at_3mib_16_corrections_budget_and_consistency(self) -> None:
        work = Path(tempfile.mkdtemp(prefix="railstore-gate-"))
        try:
            report = scenarios.pause_handover_scenario(work)
            self.assertEqual(report["pause_written"], 3 * 1024 * 1024)
            self.assertEqual(report["handover_seq"], 16)
            self.assertLessEqual(report["meter_written"], railstore.SPARE_WRITE_BUDGET)
            self.assertGreaterEqual(report["meter_written"], 4 * 1024 * 1024)
            # 16 corrected points 0..15 are all present in the spare.
            spare = open_spare(report["spare"])
            for p in range(16):
                self.assertEqual(spare.read(p), report["expected"][p])
            for p in range(16, BLOCK_COUNT):
                self.assertEqual(spare.read(p), report["seed_blocks"][p])
        finally:
            shutil.rmtree(work, ignore_errors=True)

    def test_gate_allowing_writer_threads_real(self) -> None:
        """A direct smoke test that gate blocks copy while writer proceeds."""
        work = Path(tempfile.mkdtemp(prefix="railstore-gate2-"))
        try:
            blocks = fixed_fill_blocks()
            src = create(work / "source", blocks)
            reached = threading.Event()
            release = threading.Event()

            def gate(written: int, point: int) -> None:
                reached.set()
                self.assertTrue(release.wait(10))

            t = threading.Thread(target=lambda: src.copy_to(work / "spare", gate=gate))
            t.start()
            self.assertTrue(reached.wait(10))
            # Put from yet another thread while the gate is closed.
            done = threading.Event()
            err: list[BaseException] = []

            def writer() -> None:
                try:
                    for i in range(16):
                        seq = src.put(i, make_pattern_block(i, i))
                        self.assertEqual(seq, i + 1)
                        self.assertEqual(src.read(i), make_pattern_block(i, i))
                except BaseException as exc:  # pragma: no cover
                    err.append(exc)
                finally:
                    done.set()

            wt = threading.Thread(target=writer)
            wt.start()
            self.assertTrue(done.wait(20))
            wt.join()
            self.assertEqual(err, [])
            release.set()
            t.join(20)
            self.assertFalse(t.is_alive())
            spare = open_spare(work / "spare")
            self.assertEqual(spare.seq, 16)
        finally:
            shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
