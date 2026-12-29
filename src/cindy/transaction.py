"""Moves files so that it can be undone if anything goes wrong"""

import os
import signal
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from types import FrameType

from cindy.folders import is_companion, list_leftovers, move_safely
from cindy.merge import companion_path
from cindy.plan import Move, Problem
from cindy.trash import TrashError, move_to_trash

# Ctrl+C, Ctrl+\, being asked to quit, and closing the terminal
SIGNALS = (signal.SIGINT, signal.SIGQUIT, signal.SIGTERM, signal.SIGHUP)


@dataclass(slots=True)
class Rename:
    """A file renamed in the transaction, or about to be"""

    source: Path
    target: Path
    is_done: bool = False


class Transaction:
    """Moves which are either all done, or all undone

    Undoing renames files back, so it needs no copies and no space on the disk. Empty
    directories which were created go to the Trash.
    """

    def __init__(self) -> None:
        """Start with nothing to undo"""
        self.renames: list[Rename] = []
        self.directories: list[Path] = []
        self.companions: set[Path] = set()
        self.is_stopped = False

    @contextmanager
    def delay_signals(self) -> Iterator[None]:
        """Only note attempts to stop Cindy, so that they can't break a step in half"""

        def stop(_number: int, _frame: FrameType | None) -> None:
            self.is_stopped = True

        previous = {number: signal.signal(number, stop) for number in SIGNALS}
        try:
            yield
        finally:
            for number, handler in previous.items():
                signal.signal(number, handler)

    def check_stopped(self) -> None:
        """Raise an error if there was an attempt to stop Cindy"""
        if self.is_stopped:
            raise KeyboardInterrupt

    def make_directory(self, directory: Path) -> None:
        """Create the directory and its parents, unless they exist"""
        missing = [
            path for path in (directory, *directory.parents) if not path.exists()
        ]
        if missing:
            # The outermost one, the rest is inside of it
            self.directories.append(missing[-1])
            directory.mkdir(parents=True)

    def move(self, move: Move) -> None:
        """Move the file and its companion, without overwriting anything"""
        self.check_stopped()
        companion = companion_path(move.source)
        has_companion = is_companion(companion)
        self._rename(move.source, move.target)
        # On exFAT, macOS has already moved it together with the file
        if has_companion and os.path.lexists(companion):
            self.companions.add(companion)
            self._rename(companion, companion_path(move.target))

    def _rename(self, source: Path, target: Path) -> None:
        rename = Rename(source, target)
        self.renames.append(rename)
        move_safely(source, target)
        rename.is_done = True

    def undo(self) -> tuple[list[Problem], list[Problem]]:
        """Move everything back, the last one first

        Returns files which couldn't be moved back, and separately empty directories
        which couldn't be moved to the Trash.
        """
        problems: list[Problem] = []
        empty: list[Problem] = []
        for rename in reversed(self.renames):
            source, target = rename.source, rename.target
            if not rename.is_done and os.path.lexists(source):
                # Failed, so there's nothing to undo
                continue
            # On exFAT, the move would overwrite the companion, too. Those moved
            # separately are back already, and the disk isn't exFAT
            in_the_way = {source} | ({companion_path(source)} - self.companions)
            taken = [path for path in sorted(in_the_way) if os.path.lexists(path)]
            if taken:
                reason = f"belongs to {source}, but {taken[0]} already exists"
                problems.append(Problem(target, reason))
                continue
            try:
                target.rename(source)
            except OSError as e:
                problems.append(Problem(target, f"belongs to {source}, but {e}"))
        for directory in reversed(self.directories):
            try:
                # Stays if it's needed, because something else is in it by now
                if directory.exists() and not list_leftovers(directory):
                    move_to_trash(directory)
            except (OSError, TrashError) as e:
                empty.append(Problem(directory, f"an empty directory stays, {e}"))
        return problems, empty
