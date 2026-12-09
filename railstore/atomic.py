"""Low-level local-file helpers: atomic durable writes, write accounting and
the fixed-seed deterministic fill / int16 sample codecs."""

from __future__ import annotations

import json
import os
import random
import struct
import tempfile
from typing import Any, Callable, Iterable, Optional

from .constants import BLOCK_SIZE, FILL_SEED


class WriteMeter:
    """Count payload bytes actually handed to spare-disk file writes.

    The counter covers staged block data, overwrite data and small metadata
    payloads.  It is the library-side instrument used to enforce the
    "cumulative spare writes <= 6 MiB including staging and overwrite"
    shift budget and the ">= 3 MiB written" pause trigger.
    """

    __slots__ = ("written", "writes", "by_path")

    def __init__(self) -> None:
        self.written = 0
        self.writes = 0
        self.by_path: dict[str, int] = {}

    def add(self, n: int, path: Optional[str] = None) -> None:
        if n <= 0:
            return
        self.written += int(n)
        self.writes += 1
        if path is not None:
            self.by_path[path] = self.by_path.get(path, 0) + int(n)

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return f"WriteMeter(written={self.written}, writes={self.writes})"


def fsync_dir(path: str) -> None:
    """Durably persist directory entry changes (rename/create/unlink)."""
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _write_all(f: Any, data: bytes, meter: Optional[WriteMeter], path: str) -> int:
    """Write every byte of ``data`` to binary file ``f``, counting bytes."""
    view = memoryview(data)
    total = 0
    while total < len(data):
        chunk = view[total:]
        n = f.write(chunk)
        if n is None:  # pragma: no cover - BufferedIOBase always returns int
            n = 0
        if n <= 0:
            raise OSError("short write while persisting railstore data")
        total += n
        if meter is not None:
            meter.add(n, path)
    return total


def atomic_write_bytes(
    path: str,
    data: bytes,
    *,
    meter: Optional[WriteMeter] = None,
    fsync: bool = True,
) -> None:
    """Write ``data`` to ``path`` atomically and durably.

    Data goes to a unique temp file in the same directory, is flushed and
    fsynced, then ``os.replace`` publishes it and the directory is fsynced.
    A process killed at any earlier instant leaves either the previous
    complete file or no final file at ``path`` -- never a prefix.
    """
    directory = os.path.dirname(os.path.abspath(path)) or "."
    os.makedirs(directory, exist_ok=True)
    base = os.path.basename(path)
    fd, tmp = tempfile.mkstemp(prefix="." + base + ".", suffix=".tmp", dir=directory)
    try:
        with os.fdopen(fd, "wb") as f:
            _write_all(f, data, meter, path)
            f.flush()
            if fsync:
                os.fsync(f.fileno())
        os.replace(tmp, path)
        if fsync:
            fsync_dir(directory)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def atomic_write_json(
    path: str,
    obj: Any,
    *,
    meter: Optional[WriteMeter] = None,
    indent: Optional[int] = 2,
) -> None:
    payload = json.dumps(obj, indent=indent, sort_keys=True).encode("utf-8")
    atomic_write_bytes(path, payload, meter=meter)


def read_json(path: str) -> Any:
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def fixed_fill_blocks(seed: int = FILL_SEED, count: int = 64, size: int = BLOCK_SIZE) -> list[bytes]:
    """Deterministic fixed-seed random fill: ``count`` blocks of ``size`` bytes."""
    rng = random.Random(seed)
    return [rng.randbytes(size) for _ in range(count)]


def make_pattern_block(point: int, tag: int = 0, size: int = BLOCK_SIZE) -> bytes:
    """Build a deterministic full-block correction payload.

    The block is filled with a point/tag dependent byte pattern so corrected
    blocks are unmistakable and differ from the fixed-seed random fill.
    """
    if size != BLOCK_SIZE:
        raise ValueError(f"block size must be {BLOCK_SIZE} bytes, got {size}")
    block = bytearray(size)
    # Distinct 16-bit marker at the very start (also valid LE int16 samples).
    marker = (0x4000 + (tag & 0x3FF) * 64 + (point & 0x3F)) & 0x7FFF
    struct.pack_into("<H", block, 0, marker)
    struct.pack_into("<H", block, 2, (point * 257 + tag * 131) & 0xFFFF)
    fill_byte = ((point * 17 + tag * 7 + 0x5A) & 0xFF)
    for off in range(4, size):
        block[off] = (fill_byte + (off & 0xFF) + (off >> 8)) & 0xFF
    return bytes(block)


def make_extreme_point7_block(size: int = BLOCK_SIZE) -> bytes:
    """The demo block for point 7 carrying samples -32768 and 32767.

    Sample 0 is ``-32768`` (``00 80`` little-endian) and sample 1 is
    ``32767`` (``FF 7F``); every remaining sample stays in ``[0, 32766]`` so
    the block's peak-to-peak value is exactly ``32767 - (-32768) = 65535``.
    """
    if size != BLOCK_SIZE:
        raise ValueError(f"block size must be {BLOCK_SIZE} bytes, got {size}")
    block = bytearray(size)
    struct.pack_into("<h", block, 0, -32768)
    struct.pack_into("<h", block, 2, 32767)
    # Remaining samples form a gentle deterministic ramp in [0, 32766].
    for sample_index in range(2, size // 2):
        struct.pack_into("<h", block, sample_index * 2, sample_index % 32767)
    return bytes(block)


def encode_int16_samples(values: Iterable[int]) -> bytes:
    """Encode integer samples as little-endian signed 16-bit bytes."""
    seq = list(values)
    return struct.pack("<" + "h" * len(seq), *seq)


def decode_int16_samples(block: bytes, limit: Optional[int] = None) -> list[int]:
    """Decode a block (or a prefix) as little-endian signed 16-bit samples."""
    if len(block) % 2 != 0:
        raise ValueError("block length must be even to decode int16 samples")
    n = len(block) // 2
    if limit is not None:
        n = min(n, limit)
    return list(struct.unpack_from("<" + "h" * n, block, 0))


def scan_int16_extremes(block: bytes) -> tuple[int, int, int]:
    """Return ``(min_sample, max_sample, peak_to_peak)`` for a full block."""
    samples = decode_int16_samples(block)
    lo = min(samples)
    hi = max(samples)
    return lo, hi, hi - lo
