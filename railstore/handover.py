"""The ``copy_to(spare)`` handover protocol.

Protocol
--------
1. :class:`~railstore.spare.CopySession.begin` validates that the spare path
   is absent or an empty directory and creates ``<spare>/stage/blocks``.
2. Pre-copy streams every source block into the stage via atomic block
   publishes.  A ``gate`` callback is fired (once) as soon as the spare meter
   reports at least ``MIN_SPARE_WRITE_PAUSE`` real payload bytes written
   (3 MiB).  The gate may block the copy thread; the single writer can apply
   corrections on the source meanwhile.  The gate is invoked without holding
   the source lock, so ``put`` is never blocked by the pause.
3. :func:`promote_session` takes the source write lock, reads the committed
   correction seq, and reconciles every staged block against the current
   source bytes -- re-writing only blocks that changed (the mid-copy
   corrections).  It then fsyncs the stage and atomically publishes
   ``<spare>/COMMIT`` last.

The committed spare therefore is one complete, internally consistent image
of the source at the promote linearization point (which includes every
correction acknowledged before the gate was released), and the returned number
is exactly that correction seq (``0`` with no corrections).
"""

from __future__ import annotations

import os
from typing import Any, Callable, Optional

from .atomic import WriteMeter, atomic_write_bytes, atomic_write_json, fsync_dir
from .constants import (
    BLOCK_COUNT,
    FORMAT_HANDOVER,
    FORMAT_STAGE,
    FORMAT_VERSION,
    MIN_SPARE_WRITE_PAUSE,
    STAGE_META_NAME,
    STAGE_NAME,
)
from .spare import CopySession
from .source import SourceDisk

Gate = Callable[[int, int], None]


def precopy(
    source: SourceDisk,
    session: CopySession,
    *,
    gate: Optional[Gate] = None,
    pause_at: int = MIN_SPARE_WRITE_PAUSE,
) -> WriteMeter:
    """Stream all 64 source blocks into the session stage."""
    meter = session.meter
    gate_fired = False
    for point in range(BLOCK_COUNT):
        # Block files are immutable-at-path (put publishes via rename), so a
        # concurrent put can never yield a torn read here.
        data = source.read(point)
        atomic_write_bytes(session.block_path(point), data, meter=meter)

        if gate is not None and not gate_fired and meter.written >= pause_at:
            gate_fired = True
            session.paused_at = meter.written
            session.pause_point = point
            gate(meter.written, point)
    return meter


def promote_session(source: SourceDisk, session: CopySession) -> int:
    """Reconcile the stage to the current source and publish the COMMIT marker."""
    if session.committed:
        assert session.handover_seq is not None
        return session.handover_seq

    with source.lock:
        # Linearization point of the handover: no put can be mid-commit while
        # the lock is held.  The seq and the reconciled bytes describe one
        # same source version.
        seq = int(source.meta.get("seq", 0))

        for point in range(BLOCK_COUNT):
            current = source.read(point)
            staged_path = session.block_path(point)
            try:
                with open(staged_path, "rb") as f:
                    staged = f.read()
            except FileNotFoundError:
                staged = None
            if staged != current:
                # Changed during/after the first pass (e.g. the 16 corrections
                # applied while the pre-copy gate was paused).  One 64 KiB
                # overwrite per changed block -- counted by the spare meter.
                atomic_write_bytes(staged_path, current, meter=session.meter)

        stage_meta = {
            "format": FORMAT_STAGE,
            "version": FORMAT_VERSION,
            "block_count": BLOCK_COUNT,
            "block_size": source.meta.get("block_size", 64 * 1024),
            "seq": seq,
        }
        atomic_write_json(
            os.path.join(session.stage_path, STAGE_META_NAME),
            stage_meta,
            meter=session.meter,
        )
        fsync_dir(session.stage_path)

        marker = {
            "format": FORMAT_HANDOVER,
            "version": FORMAT_VERSION,
            "block_count": BLOCK_COUNT,
            "block_size": source.meta.get("block_size", 64 * 1024),
            "seq": seq,
            "snapshot": STAGE_NAME,
        }
        # COMMIT is the last durable object: open_spare only ever follows a
        # marker whose whole referenced snapshot is complete and fsynced.
        atomic_write_json(session.commit_path, marker, meter=session.meter)
        fsync_dir(session.spare_path)

        session.mark_committed(seq)
        source._last_handover = (session.spare_path, seq)
        return seq


def copy_to(
    source: SourceDisk,
    spare: Any,
    *,
    gate: Optional[Gate] = None,
    pause_at: int = MIN_SPARE_WRITE_PAUSE,
    meter: Optional[WriteMeter] = None,
) -> int:
    """Run the full pre-copy + promote handover; return the handover seq."""
    session = CopySession.begin(spare, meter)
    source._active_session = session
    precopy(source, session, gate=gate, pause_at=pause_at)
    # The pre-copy is followed by the SourceDisk.promote() step (the same
    # idempotent public method a caller can invoke directly).
    return source.promote(session)
