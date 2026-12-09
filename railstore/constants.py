"""Fixed domain constants for the railstore task."""

from __future__ import annotations

#: Number of blocks / inspection points (point numbers 0..63).
BLOCK_COUNT = 64

#: Every block is exactly 64 KiB.
BLOCK_SIZE = 64 * 1024

#: Rail samples are little-endian signed 16-bit values.
BYTES_PER_SAMPLE = 2

#: Number of int16 samples in one block (64 KiB / 2).
SAMPLES_PER_BLOCK = BLOCK_SIZE // BYTES_PER_SAMPLE  # 32768

#: First correction number returned by a fresh single-writer store.
CORRECTION_START = 1

#: Fixed seed used by the canonical deterministic random fill.
FILL_SEED = 20261209

#: On-disk format identifiers / versions.
FORMAT_SOURCE = "railstore-source"
FORMAT_STAGE = "railstore-stage"
FORMAT_HANDOVER = "railstore-handover"
FORMAT_VERSION = 1
# Alias used by the runtime contract wording.
HANDOVER_VERSION = FORMAT_VERSION

#: The pre-copy writer pauses once the spare has actually received >= 3 MiB.
MIN_SPARE_WRITE_PAUSE = 3 * 1024 * 1024

#: Per-shift cumulative spare write budget, staging and overwrite included.
SPARE_WRITE_BUDGET = 6 * 1024 * 1024

#: Name of the atomic handover commit marker inside a spare directory.
COMMIT_NAME = "COMMIT"

#: Name of the self-contained staged snapshot directory inside a spare.
STAGE_NAME = "stage"

#: Source metadata file name.
SOURCE_META_NAME = "railstore.json"

#: Spare staged metadata file name.
STAGE_META_NAME = "railstore.json"

#: Source block directory name.
BLOCKS_DIR_NAME = "blocks"
