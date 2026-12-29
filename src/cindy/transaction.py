"""Moves files so that it can be undone if anything goes wrong"""

import os
import signal
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from types import FrameType
from typing import NoReturn

from cindy.folders import is_companion, move_safely
from cindy.merge import companion_path
from cindy.plan import Move, Problem

# Ctrl+C, being asked to quit, and closing the terminal
SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)


class Transaction:
    """Moves which are either all done, or all undone

    Undoing renames files back, so it needs no copies and no space on the disk.
    """

    def __init__(self) -> None:
        """Start with nothing to undo"""
        self.renames: list[tuple[Path, Path]] = []

    def move(self, move: Move) -> None:
        """Move the file and its companion, without overwriting anything"""
        companion = companion_path(move.source)
        has_companion = is_companion(companion)
        self._rename(move.source, move.target)
        # On exFAT, macOS has already moved it together with the file
        if has_companion and os.path.lexists(companion):
            self._rename(companion, companion_path(move.target))

    def _rename(self, source: Path, target: Path) -> None:
        # Noted first, so that an interruption can't leave a move which isn't noted
        self.renames.append((source, target))
        move_safely(source, target)

    def undo(self) -> list[Problem]:
        """Move everything back, the last one first, and return what couldn't be"""
        problems: list[Problem] = []
        for source, target in reversed(self.renames):
            if os.path.lexists(source):
                # The last one, which failed
                continue
            try:
                target.rename(source)
            except OSError as e:
                problems.append(Problem(target, f"belongs to {source}, but {e}"))
        return problems


@contextmanager
def interruptible() -> Iterator[None]:
    """Raise KeyboardInterrupt whichever way the user or the system stops Cindy"""

    def interrupt(_number: int, _frame: FrameType | None) -> NoReturn:
        raise KeyboardInterrupt

    with handle_signals(interrupt):
        yield


@contextmanager
def uninterruptible() -> Iterator[None]:
    """Ignore attempts to stop Cindy, for steps which mustn't stay half done"""
    with handle_signals(signal.SIG_IGN):
        yield


@contextmanager
def handle_signals(handler: signal._HANDLER) -> Iterator[None]:
    """Handle signals differently for a while"""
    previous = {number: signal.signal(number, handler) for number in SIGNALS}
    try:
        yield
    finally:
        for number, previous_handler in previous.items():
            signal.signal(number, previous_handler)
