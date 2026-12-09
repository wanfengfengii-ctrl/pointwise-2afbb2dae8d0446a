"""Spare (replacement) disk: staged pre-copy, atomic handover commit and
independent reopen.

Directory layout of a spare path ``S``::

    S/COMMIT                 # published LAST; atomic marker -> complete version
    S/stage/railstore.json   # staged metadata (handover seq)
    S/stage/blocks/0.blk ..  # complete 64 KiB blocks

While the pre-copy is running (or after a killed handover) ``COMMIT`` is
absent, so :func:`open_spare` raises :class:`NotReady`.  Once ``COMMIT`` is
atomically published every referenced block is already complete and fsynced,
so a reopened spare either raises ``NotReady`` or serves the whole committed
handover image.  The spare directory is fully self-contained: opening it
never touches the source path.
"""

from __future__ import annotations

import os
from typing import Any, Optional

from .atomic import WriteMeter, read_json
from .constants import (
    BLOCK_COUNT,
    BLOCK_SIZE,
    BLOCKS_DIR_NAME,
    COMMIT_NAME,
    FORMAT_HANDOVER,
    FORMAT_STAGE,
    FORMAT_VERSION,
    STAGE_META_NAME,
    STAGE_NAME,
)
from .errors import NotReady
from .source import validate_point


class CopySession:
    """One pre-copy + promote transaction targeting a spare directory."""

    def __init__(self, spare_path: str, meter: WriteMeter):
        self.spare_path = spare_path
        self.stage_path = os.path.join(spare_path, STAGE_NAME)
        self.blocks_dir = os.path.join(self.stage_path, BLOCKS_DIR_NAME)
        self.commit_path = os.path.join(spare_path, COMMIT_NAME)
        self.meter = meter
        self.committed = False
        self.handover_seq: Optional[int] = None
        self.paused_at: Optional[int] = None
        self.pause_point: Optional[int] = None

    def block_path(self, point: int) -> str:
        validate_point(point)
        return os.path.join(self.blocks_dir, f"{point}.blk")

    @classmethod
    def begin(cls, spare: Any, meter: Optional[WriteMeter] = None) -> "CopySession":
        spare_path = os.path.abspath(os.fspath(spare))
        if os.path.exists(spare_path):
            if not os.path.isdir(spare_path):
                raise ValueError(f"pre-copy target exists and is not a directory: {spare_path}")
            try:
                entries = os.listdir(spare_path)
            except OSError as exc:
                raise ValueError(f"cannot inspect pre-copy target {spare_path}: {exc}") from exc
            if entries:
                raise ValueError(
                    f"pre-copy target directory is not empty: {spare_path} "
                    "(choose an empty/new spare path; an uncommitted staging "
                    "directory is only readable via NotReady until a fresh handover)"
                )
        else:
            os.makedirs(spare_path, exist_ok=False)

        session = cls(spare_path, meter or WriteMeter())
        os.makedirs(session.blocks_dir, exist_ok=True)
        return session

    def mark_committed(self, seq: int) -> None:
        self.committed = True
        self.handover_seq = seq


class SpareDisk:
    """An independently reopened, committed handover spare disk."""

    def __init__(self, path: str, stage_path: str, marker: dict[str, Any], stage_meta: dict[str, Any]):
        self._path = path
        self._stage_path = stage_path
        self._marker = marker
        self._stage_meta = stage_meta
        self._seq = int(marker.get("seq", stage_meta.get("seq", 0)))

    @property
    def path(self) -> str:
        return self._path

    @property
    def stage_path(self) -> str:
        return self._stage_path

    @property
    def seq(self) -> int:
        """Handover correction number captured by this version (0 if none)."""
        return self._seq

    @property
    def handover_seq(self) -> int:
        return self._seq

    @property
    def marker(self) -> dict[str, Any]:
        return self._marker

    def block_path(self, point: Any) -> str:
        p = validate_point(point)
        return os.path.join(self._stage_path, BLOCKS_DIR_NAME, f"{p}.blk")

    def read(self, point: Any) -> bytes:
        """Read the handover image bytes of ``point`` (exactly 64 KiB)."""
        p = validate_point(point)
        path = self.block_path(p)
        try:
            with open(path, "rb") as f:
                data = f.read()
        except FileNotFoundError as exc:
            raise NotReady(f"handover block {p} is not present in {self._path}") from exc
        if len(data) != BLOCK_SIZE:
            # A committed marker must never reference a partial block; treat
            # any such inconsistency as "not ready" rather than serving torn data.
            raise NotReady(f"handover block {p} in {self._path} is incomplete: {len(data)} bytes")
        return data

    def all_blocks(self) -> list[bytes]:
        return [self.read(p) for p in range(BLOCK_COUNT)]


def _not_ready(reason: str) -> NotReady:
    return NotReady(reason)


def open_spare(spare: Any) -> SpareDisk:
    """Reopen a spare disk independently.

    Raises :class:`NotReady` when no complete committed handover exists
    (path missing, no ``COMMIT`` marker, bad marker/metadata, or incomplete
    blocks).  On success the returned :class:`SpareDisk` serves the complete
    handover version with no dependency on the original source directory.
    """
    path = os.path.abspath(os.fspath(spare))
    commit_path = os.path.join(path, COMMIT_NAME)

    if not os.path.isdir(path) or not os.path.isfile(commit_path):
        raise _not_ready(f"spare handover has not started/committed: {path}")

    try:
        marker = read_json(commit_path)
    except (ValueError, OSError) as exc:
        raise _not_ready(f"spare commit marker unreadable at {commit_path}: {exc}") from exc

    if not isinstance(marker, dict):
        raise _not_ready(f"spare commit marker is not a JSON object: {commit_path}")
    if marker.get("format") != FORMAT_HANDOVER:
        raise _not_ready(f"unexpected spare marker format {marker.get('format')!r}: {commit_path}")
    if marker.get("version") != FORMAT_VERSION:
        raise _not_ready(f"unsupported spare marker version {marker.get('version')!r}")
    if marker.get("block_count") != BLOCK_COUNT:
        raise _not_ready(f"spare marker block_count invalid: {marker.get('block_count')!r}")
    if marker.get("block_size") != BLOCK_SIZE:
        raise _not_ready(f"spare marker block_size invalid: {marker.get('block_size')!r}")

    stage_name = marker.get("snapshot", STAGE_NAME)
    if not isinstance(stage_name, str) or os.path.isabs(stage_name) or ".." in stage_name.split(os.sep):
        raise _not_ready(f"spare marker references unsafe snapshot {stage_name!r}")
    stage_path = os.path.join(path, stage_name)
    meta_path = os.path.join(stage_path, STAGE_META_NAME)

    try:
        stage_meta = read_json(meta_path)
    except (ValueError, OSError) as exc:
        raise _not_ready(f"spare stage metadata unreadable at {meta_path}: {exc}") from exc
    if not isinstance(stage_meta, dict) or stage_meta.get("format") != FORMAT_STAGE:
        raise _not_ready(f"spare stage metadata invalid at {meta_path}")
    if stage_meta.get("block_count") != BLOCK_COUNT or stage_meta.get("block_size") != BLOCK_SIZE:
        raise _not_ready(f"spare stage metadata declares wrong geometry at {meta_path}")

    # Verify every block is complete before announcing the disk ready.
    blocks_dir = os.path.join(stage_path, BLOCKS_DIR_NAME)
    for point in range(BLOCK_COUNT):
        block_path = os.path.join(blocks_dir, f"{point}.blk")
        try:
            size = os.path.getsize(block_path)
        except OSError as exc:
            raise _not_ready(f"spare block {point} missing: {block_path}") from exc
        if size != BLOCK_SIZE:
            raise _not_ready(f"spare block {point} incomplete ({size} bytes)")

    return SpareDisk(path, stage_path, marker, stage_meta)
