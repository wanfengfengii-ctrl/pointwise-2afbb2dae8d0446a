"""Deterministic fault injection seams for crash verification.

The production library never reads these variables unless the verification
child process deliberately sets them.  They let the verify command pause a
write after only a byte prefix has reached disk (or immediately after the
atomic block rename, before the correction metadata commit), print a ready
marker and then sleep until the parent issues SIGKILL.

Environment variables
---------------------
RAILSTORE_FAULT:
    ``put_prefix``   -> persist only RAILSTORE_FAULT_PREFIX bytes of a put
                       block temp file, signal ready, then block forever.
    ``put_published``-> finish the block atomic replace + directory fsync,
                       signal ready, then block before metadata commit.
    ``copy_pause``   -> the copy gate signals at 3 MiB and blocks forever.
RAILSTORE_FAULT_PREFIX:
    number of prefix bytes to persist in ``put_prefix`` (default 4096).
"""

from __future__ import annotations

import os
import sys
import time

FAULT_ENV = "RAILSTORE_FAULT"
PREFIX_ENV = "RAILSTORE_FAULT_PREFIX"

READY_PREFIX = "RAILSTORE_FAULT_READY"


def fault_spec() -> str | None:
    return os.environ.get(FAULT_ENV) or None


def fault_prefix_bytes(default: int = 4096) -> int:
    raw = os.environ.get(PREFIX_ENV)
    if raw is None:
        return default
    try:
        n = int(raw)
    except ValueError:
        return default
    return max(0, n)


def signal_ready(stage: str, **extra: object) -> None:
    fields = [READY_PREFIX, stage]
    for key, value in extra.items():
        fields.append(f"{key}={value}")
    sys.stdout.write(" ".join(fields) + "\n")
    sys.stdout.flush()


def hold_until_killed() -> None:
    """Block without exiting; the verification parent sends SIGKILL."""
    while True:
        time.sleep(3600)


def hit(stage: str, **extra: object) -> None:
    """If the selected fault matches ``stage``, signal and block."""
    if fault_spec() == stage:
        signal_ready(stage, **extra)
        hold_until_killed()
