"""Exception types for railstore.

``ValueError`` is the contract for all bad arguments / bad creation targets.
:class:`NotReady` is the only state error raised when a spare disk has no
committed complete handover version.
"""

from __future__ import annotations


class RailstoreError(Exception):
    """Base class for all railstore-specific errors."""


class ValidationError(ValueError, RailstoreError):
    """Invalid point, block length, block count or target directory.

    It subclasses :class:`ValueError` so callers using the standard contract
    ``except ValueError`` still catch it.
    """


class NotReady(RailstoreError):
    """A spare disk cannot yet be read because no handover is committed.

    A spare directory may contain partial pre-copy staging.  Until the
    atomic commit marker is published, :func:`railstore.open_spare` raises
    this exception; it never returns a torn or mixed version.
    """
