"""railstore: crash-consistent local rail-inspection block store.

The library models the track-inspection station workflow described in the
task:

* a *source* (old disk) holds exactly ``BLOCK_COUNT`` blocks of
  ``BLOCK_SIZE`` bytes each (points ``0..63``); samples inside a block are
  little-endian signed 16-bit integers;
* a single writer applies whole-block corrections with :meth:`SourceDisk.put`
  which return consecutive correction numbers starting at ``1``;
* :meth:`SourceDisk.copy_to` performs a pre-copy into a spare directory and
  atomically promotes a complete handover version, returning the handover
  correction number (``0`` when no correction was ever acknowledged);
* :func:`open_spare` reopens a handed-over spare independently.  Before the
  handover commit exists it raises :class:`NotReady`; afterwards it always
  exposes the complete handover image.

Only the Python standard library and the local filesystem are used.
"""

from .constants import (
    BLOCK_COUNT,
    BLOCK_SIZE,
    BYTES_PER_SAMPLE,
    CORRECTION_START,
    FILL_SEED,
    FORMAT_SOURCE,
    FORMAT_HANDOVER,
    HANDOVER_VERSION,
    MIN_SPARE_WRITE_PAUSE,
    SPARE_WRITE_BUDGET,
    SAMPLES_PER_BLOCK,
)
from .errors import NotReady, RailstoreError, ValidationError
from .atomic import (
    WriteMeter,
    fixed_fill_blocks,
    encode_int16_samples,
    decode_int16_samples,
    scan_int16_extremes,
)
from .source import SourceDisk, RailStore, RailSource, create, open_source
from .spare import SpareDisk, open_spare, CopySession
from .handover import copy_to

__version__ = "1.0.0"

__all__ = [
    "BLOCK_COUNT",
    "BLOCK_SIZE",
    "BYTES_PER_SAMPLE",
    "CORRECTION_START",
    "FILL_SEED",
    "FORMAT_SOURCE",
    "FORMAT_HANDOVER",
    "HANDOVER_VERSION",
    "MIN_SPARE_WRITE_PAUSE",
    "SPARE_WRITE_BUDGET",
    "SAMPLES_PER_BLOCK",
    "NotReady",
    "RailstoreError",
    "ValidationError",
    "WriteMeter",
    "fixed_fill_blocks",
    "encode_int16_samples",
    "decode_int16_samples",
    "scan_int16_extremes",
    "SourceDisk",
    "RailStore",
    "RailSource",
    "SpareDisk",
    "CopySession",
    "create",
    "open_source",
    "open_spare",
    "copy_to",
    "__version__",
]
