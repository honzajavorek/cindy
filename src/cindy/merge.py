"""Decides how to merge two directories, without touching any of them"""

import unicodedata
from collections.abc import Iterable
from dataclasses import dataclass
from enum import Enum, auto
from itertools import count
from pathlib import Path

from cindy.plan import Move

IMPOSTOR = "named like a file where macOS keeps metadata, but it's something else"


class Kind(Enum):
    """What's at a path"""

    NOTHING = auto()
    FILE = auto()
    DIRECTORY = auto()
    LINK = auto()
    OTHER = auto()


@dataclass(frozen=True, slots=True)
class Found:
    """What's under the same name in the source and in the target directory

    Locked means that the source can't be moved. Orphan means that the target has only
    a companion of the file. Same means that both are files with the same content.
    Impostor is named like a companion of another file, but isn't one. Unread means that
    both are files of the same size, but comparing them would need a download.
    """

    source: Kind
    target: Kind
    locked: bool = False
    orphan: bool = False
    same: bool = False
    impostor: bool = False
    unread: bool = False


class State(Enum):
    """How the target directory differs under the same name"""

    MISSING = auto()
    IDENTICAL = auto()
    DIFFERENT = auto()
    NESTED = auto()
    UNKNOWN = auto()


def decide(found: Found) -> State | str:
    """Decide how to merge what was found, or explain why it can't be done"""
    if found.impostor:
        # On exFAT, macOS moves it with the other file, and may delete it
        return IMPOSTOR
    if found.source is found.target is Kind.DIRECTORY:
        return State.NESTED
    if found.same:
        return State.IDENTICAL
    if found.unread:
        return State.UNKNOWN
    return find_problem(found) or (
        State.MISSING if found.target is Kind.NOTHING else State.DIFFERENT
    )


def find_problem(found: Found) -> str | None:
    """Explain why what was found can't be moved, or return None if it can"""
    kinds = {found.source, found.target}
    if Kind.LINK in kinds:
        # Relative links would stop working, and a link in the target may lead back to
        # the source, which would then look like its own duplicate
        return "a link, here or in the target directory"
    if found.target is not Kind.NOTHING and kinds != {Kind.FILE}:
        return "not the same kind as in the target"
    if found.orphan:
        # On exFAT, the move would overwrite it
        return "the target has its ._ file, but not the file itself"
    return "locked or not writable" if found.locked else None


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

    Duplicates are files the target directory already has, byte for byte. Unread are
    those which can't be told from duplicates without a download.
    """

    moves: tuple[Move, ...]
    duplicates: tuple[Path, ...]
    unread: tuple[Path, ...] = ()


def plan_merge(entries: Iterable[Entry]) -> MergePlan:
    """Plan what to move and under what name, so that nothing is overwritten"""
    moves: list[Move] = []
    duplicates: list[Path] = []
    unread: list[Path] = []
    for entry in entries:
        if entry.state is State.IDENTICAL:
            duplicates.append(entry.source)
        elif entry.state is State.UNKNOWN:
            unread.append(entry.source)
        elif entry.state is State.MISSING:
            moves.append(Move(entry.source, entry.target, "the same name"))
        else:
            target = number_path(entry.target, entry.siblings)
            reason = f"a new name, {entry.target.name} is a different file"
            moves.append(Move(entry.source, target, reason))
    return MergePlan(tuple(moves), tuple(duplicates), tuple(unread))


def number_path(path: Path, taken: Iterable[str]) -> Path:
    """Add the lowest free number to the name, e.g. x (2).jpg

    Names in the source directory have to be among the taken ones, too. Then two files
    can't get the same name: numbers are only added, so different names stay different.
    """
    names = tuple(taken)
    candidates = (path.with_stem(f"{path.stem} ({number})") for number in count(2))
    return next(candidate for candidate in candidates if is_free(candidate, names))


def is_free(path: Path, taken: Iterable[str]) -> bool:
    """Tell whether neither the name nor the name of its companion is taken"""
    keys = {name_key(name) for name in taken}
    return keys.isdisjoint({name_key(path.name), name_key(companion_path(path).name)})


def companion_path(path: Path) -> Path:
    """Get where macOS keeps metadata of the file on disks which can't, e.g. exFAT"""
    return path.with_name(f"._{path.name}")


def name_key(name: str) -> str:
    """Make names equal if any file system could take them for the same name"""
    return unicodedata.normalize("NFC", unicodedata.normalize("NFC", name).casefold())
