"""Command line entry point for railstore.

Registered in ``.pointwise-runtime.json``::

    python3 -B -m railstore.cli setup
    python3 -B -m railstore.cli verify
    python3 -B -m railstore.cli demo

The hidden-ish scenario subcommands are used by the verify subprocess
force-kill tests:

    crash-put     run one fault-instrumented put (killed by the parent)
    crash-copy    run copy_to with the 3 MiB gate blocking forever
    read-spare    reopen a spare in a fresh process and report point bytes
"""

from __future__ import annotations

import argparse
import hashlib
import json
import struct
import sys
from typing import Optional, Sequence

from . import __version__, faults, scenarios
from .atomic import make_pattern_block
from .constants import BLOCK_COUNT, BLOCK_SIZE
from .errors import NotReady
from .source import open_source
from .spare import open_spare


def _cmd_setup(_args: argparse.Namespace) -> int:
    import railstore

    print(f"railstore setup ok: railstore {railstore.__version__}")
    print(f"python {sys.version.split()[0]} executable={sys.executable}")
    print(f"domain: {railstore.BLOCK_COUNT} blocks x {railstore.BLOCK_SIZE} bytes "
          f"({railstore.BLOCK_COUNT * railstore.BLOCK_SIZE} bytes total)")
    # Minimal import/contract sanity so setup fails loudly if the package is
    # not usable from the repository root.
    assert railstore.BLOCK_COUNT == 64
    assert railstore.BLOCK_SIZE == 65536
    assert callable(railstore.create) and callable(railstore.open_source)
    assert callable(railstore.open_spare)
    print("railstore package import and constants OK (stdlib only, no install)")
    return 0


def _cmd_verify(_args: argparse.Namespace) -> int:
    from .verify import run_verify

    return run_verify()


def _cmd_demo(_args: argparse.Namespace) -> int:
    from .demo import run_demo

    return run_demo()


def _cmd_crash_put(args: argparse.Namespace) -> int:
    source = open_source(args.source)
    block = make_pattern_block(args.point, tag=args.tag)
    digest = hashlib.sha256(block).hexdigest()
    print(f"RAILSTORE_CRASH_PUT_START point={args.point} "
          f"len={len(block)} sha256={digest}", flush=True)
    seq = source.put(args.point, block)
    print(f"RAILSTORE_CRASH_PUT_DONE seq={seq}", flush=True)
    return 0


def _cmd_crash_copy(args: argparse.Namespace) -> int:
    source = open_source(args.source)

    def gate(written: int, point: int) -> None:
        # Signal the deterministic ready marker and block until SIGKILL.
        faults.hit("copy_pause", written=written, point=point)

    seq = source.copy_to(args.spare, gate=gate)
    print(f"RAILSTORE_CRASH_COPY_DONE seq={seq}", flush=True)
    return 0


def _cmd_read_spare(args: argparse.Namespace) -> int:
    spare = open_spare(args.spare)
    if args.all_points:
        hasher = hashlib.sha256()
        for point in range(BLOCK_COUNT):
            block = spare.read(point)
            if len(block) != BLOCK_SIZE:
                raise AssertionError(f"point {point} has {len(block)} bytes")
            hasher.update(block)
        print(
            f"RAILSTORE_SPARE_ALL seq={spare.seq} points={BLOCK_COUNT} "
            f"bytes={BLOCK_COUNT * BLOCK_SIZE} sha256={hasher.hexdigest()}",
            flush=True,
        )
        return 0

    block = spare.read(args.point)
    first_samples = list(struct.unpack_from("<4h", block, 0))
    payload = {
        "marker": "RAILSTORE_SPARE_READ",
        "seq": spare.seq,
        "point": args.point,
        "len": len(block),
        "sha256": hashlib.sha256(block).hexdigest(),
        "first_samples": first_samples,
    }
    print("RAILSTORE_SPARE_READ " + json.dumps(payload, sort_keys=True), flush=True)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m railstore.cli",
        description="railstore local rail-inspection block store CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("setup", help="environment/import check (registered setup entry)")
    sub.add_parser("verify", help="run unit tests and live thread/kill verification")
    sub.add_parser("demo", help="run the handover demo with extreme int16 samples")

    p_crash_put = sub.add_parser("crash-put", help="fault-instrumented put for kill tests")
    p_crash_put.add_argument("--source", required=True)
    p_crash_put.add_argument("--point", required=True, type=int)
    p_crash_put.add_argument("--tag", required=True, type=int)
    p_crash_put.set_defaults(func=_cmd_crash_put)

    p_crash_copy = sub.add_parser("crash-copy", help="gated copy for kill tests")
    p_crash_copy.add_argument("--source", required=True)
    p_crash_copy.add_argument("--spare", required=True)
    p_crash_copy.set_defaults(func=_cmd_crash_copy)

    p_read = sub.add_parser("read-spare", help="reopen a spare and read a point")
    p_read.add_argument("--spare", required=True)
    p_read.add_argument("--point", type=int, default=7)
    p_read.add_argument("--all-points", "--all", dest="all_points",
                        action="store_true", help="read and hash all 64 blocks")
    p_read.set_defaults(func=_cmd_read_spare)

    p_setup = sub.add_parser("setup-cli", help=argparse.SUPPRESS)
    p_setup.set_defaults(func=_cmd_setup)

    # The three registered commands do not need parser arguments beyond their
    # own subcommand; bind handlers explicitly.
    for name, handler in (("setup", _cmd_setup), ("verify", _cmd_verify), ("demo", _cmd_demo)):
        sub.choices[name].set_defaults(func=handler)
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return int(args.func(args))
    except NotReady as exc:
        print(f"railstore NotReady: {exc}", file=sys.stderr)
        return 2
    except (ValueError, OSError) as exc:
        print(f"railstore error: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print("railstore interrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
