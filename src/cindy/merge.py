"""Decides how to merge two directories, without touching any of them"""

import unicodedata
from collections.abc import Iterable
from dataclasses import dataclass
from enum import Enum, auto
from itertools import count
from pathlib import Path

from cindy.plan import Move


class State(Enum):
    """What's in the target directory under the same name"""

    MISSING = auto()
    IDENTICAL = auto()
    DIFFERENT = auto()


@dataclass(frozen=True, slots=True)
class Entry:
    """A file or a whole directory to be merged

    Siblings are names which are taken, in the source and target directory together.
    """

    source: Path
    target: Path
    state: State
    siblings: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class MergePlan:
    """What to do with the entries

    Duplicates are files the target directory already has, byte for byte.
    """

    moves: tuple[Move, ...]
    duplicates: tuple[Path, ...]


def plan_merge(entries: Iterable[Entry]) -> MergePlan:
    """Plan what to move and under what name, so that nothing is overwritten"""
    moves: list[Move] = []
    duplicates: list[Path] = []
    for entry in entries:
        if entry.state is State.IDENTICAL:
            duplicates.append(entry.source)
        elif entry.state is State.MISSING:
            moves.append(Move(entry.source, entry.target, "the same name"))
        else:
            target = number_path(entry.target, entry.siblings)
            reason = f"a new name, {entry.target.name} is a different file"
            moves.append(Move(entry.source, target, reason))
    return MergePlan(tuple(moves), tuple(duplicates))


def number_path(path: Path, taken: Iterable[str]) -> Path:
    """Add the lowest free number to the name, e.g. x (2).jpg

    Names in the source directory have to be among the taken ones, too. Then two files
    can't get the same name: numbers are only added, so different names stay different.
    """
    keys = {name_key(name) for name in taken}
    candidates = (path.with_stem(f"{path.stem} ({number})") for number in count(2))
    return next(
        candidate
        for candidate in candidates
        if keys.isdisjoint(
            {name_key(candidate.name), name_key(companion_path(candidate).name)}
        )
    )


def companion_path(path: Path) -> Path:
    """Get where macOS keeps metadata of the file on disks which can't, e.g. exFAT"""
    return path.with_name(f"._{path.name}")


def name_key(name: str) -> str:
    """Make names equal if any file system could take them for the same name"""
    return unicodedata.normalize("NFC", unicodedata.normalize("NFC", name).casefold())
