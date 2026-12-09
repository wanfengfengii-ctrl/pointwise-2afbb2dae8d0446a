"""The source (old) railstore disk.

Layout (all under one local directory)::

    <source>/railstore.json          # committed metadata + correction counter
    <source>/blocks/0.blk ... 63.blk # exactly 64 KiB payload per point

Every ``put`` publishes the new block with a temp-file + fsync +
``os.replace`` sequence and only then atomically advances the durable
correction counter.  A crash therefore leaves acknowledged corrections
fully durable, while an unacknowledged correction is observable either as the
previous whole block or as the new whole block -- never as a torn block.
"""

from __future__ import annotations

import os
import tempfile
import threading
from typing import Any, Optional, Sequence

from . import faults
from .atomic import (
    _write_all,
    atomic_write_json,
    fsync_dir,
    read_json,
)
from .constants import (
    BLOCK_COUNT,
    BLOCK_SIZE,
    BLOCKS_DIR_NAME,
    CORRECTION_START,
    FORMAT_SOURCE,
    FORMAT_VERSION,
    SOURCE_META_NAME,
)
from .errors import NotReady, RailstoreError, ValidationError  # noqa: F401  (re-exported semantics)


def validate_point(point: Any) -> int:
    if isinstance(point, bool) or not isinstance(point, int):
        raise ValueError(f"point must be an integer in 0..{BLOCK_COUNT - 1}, got {point!r}")
    if not 0 <= point < BLOCK_COUNT:
        raise ValueError(f"point {point} out of range 0..{BLOCK_COUNT - 1}")
    return point


def validate_block(block: Any) -> bytes:
    if isinstance(block, (str, bytes, bytearray, memoryview)):
        try:
            data = bytes(block)
        except (TypeError, ValueError) as exc:
            raise ValueError("block must be a 64 KiB bytes-like object") from exc
    else:
        raise ValueError("block must be a bytes-like object of exactly 64 KiB")
    if len(data) != BLOCK_SIZE:
        raise ValueError(f"block length {len(data)} is invalid: expected exactly {BLOCK_SIZE} bytes")
    return data


def _normalize_initial_blocks(blocks: Any) -> Optional[list[bytes]]:
    """Normalize the ``blocks`` argument of :func:`create`.

    Accepts either:

    * a sequence of exactly ``BLOCK_COUNT`` bytes-like blocks, each exactly
      ``BLOCK_SIZE`` bytes (the usual fixed-seed random fill is produced by
      the caller via :func:`railstore.fixed_fill_blocks`); or
    * the integer ``BLOCK_COUNT`` (64), which selects the library's canonical
      fixed-seed random fill; or
    * ``None``, same canonical fill.

    Anything else raises :class:`ValueError` before the filesystem is touched.
    """
    if blocks is None:
        return None
    if isinstance(blocks, int) and not isinstance(blocks, bool):
        if blocks != BLOCK_COUNT:
            raise ValueError(f"block count {blocks} is invalid: fixed domain requires {BLOCK_COUNT}")
        return None
    if isinstance(blocks, (bytes, bytearray, memoryview)):
        raise ValueError(
            f"create(source, blocks) expects {BLOCK_COUNT} block payloads, "
            "not a single raw block; pass a sequence of 64 blocks"
        )
    try:
        materialized = list(blocks)
    except TypeError as exc:
        raise ValueError("create(source, blocks) requires a sequence of 64 blocks") from exc
    if len(materialized) != BLOCK_COUNT:
        raise ValueError(f"block count {len(materialized)} is invalid: expected exactly {BLOCK_COUNT}")
    normalized: list[bytes] = []
    for index, item in enumerate(materialized):
        try:
            data = bytes(item)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"block {index} is not a bytes-like payload") from exc
        if len(data) != BLOCK_SIZE:
            raise ValueError(
                f"block {index} length {len(data)} is invalid: expected exactly {BLOCK_SIZE} bytes"
            )
        normalized.append(data)
    return normalized


def _cleanup_stale_temps(root: str) -> None:
    """Best-effort removal of temp files left by a killed writer."""
    for directory in (root, os.path.join(root, BLOCKS_DIR_NAME)):
        try:
            names = os.listdir(directory)
        except FileNotFoundError:
            continue
        for name in names:
            if name.endswith(".tmp") and name.startswith("."):
                try:
                    os.unlink(os.path.join(directory, name))
                except OSError:
                    pass


class SourceDisk:
    """An opened source (old) railstore disk."""

    def __init__(self, path: str, meta: dict[str, Any]):
        self._path = os.path.abspath(os.fspath(path))
        self._meta = meta
        self._lock = threading.RLock()
        # Last committed handover produced through this instance.
        self._last_handover: Optional[tuple[str, int]] = None
        self._active_session: Any = None

    # ------------------------------------------------------------------ props
    @property
    def path(self) -> str:
        return self._path

    @property
    def meta(self) -> dict[str, Any]:
        return self._meta

    @property
    def lock(self) -> threading.RLock:
        return self._lock

    @property
    def seq(self) -> int:
        """Number of acknowledged corrections (also the next seq minus one)."""
        with self._lock:
            return int(self._meta.get("seq", CORRECTION_START - 1))

    @property
    def blocks_dir(self) -> str:
        return os.path.join(self._path, BLOCKS_DIR_NAME)

    def block_path(self, point: int) -> str:
        validate_point(point)
        return os.path.join(self.blocks_dir, f"{point}.blk")

    # ------------------------------------------------------------------ reads
    def read(self, point: Any) -> bytes:
        """Read the original committed bytes of ``point`` (exactly 64 KiB)."""
        p = validate_point(point)
        path = self.block_path(p)
        try:
            with open(path, "rb") as f:
                data = f.read()
        except FileNotFoundError as exc:
            raise RailstoreError(f"block {p} is missing from source {self._path}") from exc
        if len(data) != BLOCK_SIZE:
            raise RailstoreError(
                f"block {p} in source {self._path} is corrupt: {len(data)} bytes"
            )
        return data

    def current_block_bytes(self, point: int) -> bytes:
        """Lock-protected read used by the handover reconciliation."""
        with self._lock:
            return self.read(point)

    # ----------------------------------------------------------------- writes
    def put(self, point: Any, block: Any) -> int:
        """Apply one whole-block correction.

        On success returns the consecutive correction number, starting at
        ``1`` for the first acknowledged correction of a store (and continuing
        monotonically across reopen for corrections that were acknowledged).
        Invalid arguments raise :class:`ValueError` and leave the disk unchanged.
        """
        p = validate_point(point)
        data = validate_block(block)

        with self._lock:
            next_seq = int(self._meta.get("seq", 0)) + 1
            self._publish_block_atomic(p, next_seq, data)

            self._meta["seq"] = next_seq
            point_seq = self._meta.setdefault("point_seq", {})
            point_seq[str(p)] = next_seq
            atomic_write_json(os.path.join(self._path, SOURCE_META_NAME), self._meta)
            return next_seq

    def _publish_block_atomic(self, point: int, seq: int, data: bytes) -> None:
        """Durably replace ``blocks/<point>.blk`` with ``data``.

        Includes the ``RAILSTORE_FAULT`` injection points used by the verify
        subprocess force-kill test.  Without those env vars this is a normal
        temp-file + fsync + rename + directory-fsync commit.
        """
        blocks_dir = self.blocks_dir
        os.makedirs(blocks_dir, exist_ok=True)
        final_path = os.path.join(blocks_dir, f"{point}.blk")
        fd, tmp_path = tempfile.mkstemp(
            prefix=f".p{point}.c{seq}.", suffix=".tmp", dir=blocks_dir
        )
        spec = faults.fault_spec()
        prefix_n = faults.fault_prefix_bytes()
        try:
            with os.fdopen(fd, "wb") as f:
                if spec == "put_prefix" and 0 <= prefix_n < len(data):
                    # Simulate a crash after only a byte prefix was persisted.
                    f.write(memoryview(data)[:prefix_n])
                    f.flush()
                    os.fsync(f.fileno())
                    faults.signal_ready(
                        "put_prefix", point=point, seq=seq, prefix=prefix_n
                    )
                    faults.hold_until_killed()  # pragma: no cover - killed
                _write_all(f, data, None, final_path)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, final_path)
            fsync_dir(blocks_dir)
            # Crash window: new whole block is visible but metadata (and the
            # put acknowledgement) has not been committed yet.
            faults.hit("put_published", point=point, seq=seq)
        except BaseException:
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
            raise

    def _publish_initial_block(self, point: int, payload: bytes) -> None:
        """Create-time block publish (atomic temp + rename, no fault seam)."""
        from .atomic import atomic_write_bytes

        atomic_write_bytes(self.block_path(point), payload)

    # ------------------------------------------------------------- handover
    def copy_to(self, spare: Any, **kwargs: Any) -> int:
        """Pre-copy this source into ``spare`` and atomically promote it.

        See :func:`railstore.handover.copy_to` for the gate/meter hooks used
        by the verification scenario.  Returns the handover correction number
        (the latest acknowledged correction seq; ``0`` with no corrections).
        """
        from .handover import copy_to as _copy_to

        return _copy_to(self, spare, **kwargs)

    def promote(self, session: Any = None) -> int:
        """Finalize a staged handover.

        Ordinary callers use :meth:`copy_to`, which runs pre-copy and promote
        in one call.  This method is also usable directly: with no argument it
        promotes/returns the session most recently created by this instance
        (idempotent once committed), and with an explicit :class:`CopySession`
        it commits that session.
        """
        from .handover import promote_session

        if session is None:
            session = self._active_session
            if session is None:
                return int(self._meta.get("seq", 0))
        return promote_session(self, session)


# Common alternative class names for the old-disk instance.
RailStore = SourceDisk
RailSource = SourceDisk


def create(source: Any, blocks: Any = None, *, seed: Optional[int] = None) -> SourceDisk:
    """Create a new source disk at ``source`` initialized with ``blocks``.

    ``blocks`` is a sequence of 64 blocks of 64 KiB bytes (use
    :func:`railstore.fixed_fill_blocks` for the fixed-seed random fill), the
    integer ``64``, or ``None`` (both select the canonical fixed-seed fill).

    Raises :class:`ValueError` for illegal block counts/lengths or a
    non-empty existing creation target.  Validation happens before any disk
    mutation so invalid input leaves existing data untouched.
    """
    from .atomic import fixed_fill_blocks

    initial = _normalize_initial_blocks(blocks)
    if initial is None:
        initial = fixed_fill_blocks(seed if seed is not None else 20261209)

    source_path = os.path.abspath(os.fspath(source))
    if os.path.exists(source_path):
        if not os.path.isdir(source_path):
            raise ValueError(f"create target exists and is not a directory: {source_path}")
        try:
            existing = os.listdir(source_path)
        except OSError as exc:
            raise ValueError(f"cannot inspect create target {source_path}: {exc}") from exc
        if existing:
            raise ValueError(
                f"create target directory is not empty: {source_path} "
                "(use open_source for an existing railstore disk)"
            )
    else:
        os.makedirs(source_path, exist_ok=False)

    blocks_dir = os.path.join(source_path, BLOCKS_DIR_NAME)
    os.makedirs(blocks_dir, exist_ok=True)

    meta: dict[str, Any] = {
        "format": FORMAT_SOURCE,
        "version": FORMAT_VERSION,
        "block_count": BLOCK_COUNT,
        "block_size": BLOCK_SIZE,
        "seq": 0,
        "point_seq": {str(p): 0 for p in range(BLOCK_COUNT)},
    }
    if blocks is None or (isinstance(blocks, int) and not isinstance(blocks, bool)) or seed is not None:
        meta["fill_seed"] = seed if seed is not None else 20261209

    disk = SourceDisk(source_path, meta)
    for point, payload in enumerate(initial):
        disk._publish_initial_block(point, payload)
    atomic_write_json(os.path.join(source_path, SOURCE_META_NAME), meta)
    fsync_dir(source_path)
    return disk


def open_source(source: Any) -> SourceDisk:
    """Reopen an existing source (old) disk independently of any process."""
    source_path = os.path.abspath(os.fspath(source))
    meta_path = os.path.join(source_path, SOURCE_META_NAME)
    try:
        meta = read_json(meta_path)
    except FileNotFoundError as exc:
        raise FileNotFoundError(f"no railstore source at {source_path}") from exc
    except (ValueError, OSError) as exc:
        raise ValueError(f"source metadata at {meta_path} is unreadable: {exc}") from exc

    if not isinstance(meta, dict):
        raise ValueError(f"source metadata at {meta_path} is not a JSON object")
    if meta.get("format") != FORMAT_SOURCE:
        raise ValueError(f"not a railstore source: {meta_path} (format={meta.get('format')!r})")
    if meta.get("version") != FORMAT_VERSION:
        raise ValueError(f"unsupported source metadata version: {meta.get('version')!r}")
    if meta.get("block_count") != BLOCK_COUNT:
        raise ValueError(f"invalid block_count {meta.get('block_count')!r}: expected {BLOCK_COUNT}")
    if meta.get("block_size") != BLOCK_SIZE:
        raise ValueError(f"invalid block_size {meta.get('block_size')!r}: expected {BLOCK_SIZE}")

    blocks_dir = os.path.join(source_path, BLOCKS_DIR_NAME)
    for point in range(BLOCK_COUNT):
        block_path = os.path.join(blocks_dir, f"{point}.blk")
        try:
            size = os.path.getsize(block_path)
        except OSError as exc:
            raise ValueError(f"source block {point} is missing at {block_path}: {exc}") from exc
        if size != BLOCK_SIZE:
            raise ValueError(f"source block {point} has invalid size {size}: expected {BLOCK_SIZE}")

    _cleanup_stale_temps(source_path)
    return SourceDisk(source_path, meta)
