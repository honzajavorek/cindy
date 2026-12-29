"""Compares directories to be merged"""

import filecmp
import os
from pathlib import Path

from cindy.merge import Entry, State, companion_path
from cindy.plan import Move, Problem

# Only remembers how Finder shows the directory
FINDER_FILE = ".DS_Store"

# The first bytes of files where macOS keeps metadata of other files
COMPANION_MAGIC = bytes.fromhex("00051607")


def find_overlap(source: Path, target: Path) -> str | None:
    """Explain why the directories can't be merged, or return None if they can

    Asks the file system, because paths can differ in case and still be the same.
    """
    source, target = source.resolve(), target.resolve()
    if source.samefile(target):
        return "Both are the same directory"
    if any(parent.samefile(source) for parent in target.parents):
        return f"{target} is inside {source}"
    if any(parent.samefile(target) for parent in source.parents):
        return f"{source} is inside {target}"
    if source.stat().st_dev != target.stat().st_dev:
        # Copying would lose some metadata, e.g. the date of creation or Finder tags
        return "Each is on a different disk, and Cindy only moves files, never copies"
    return None


def compare(source: Path, target: Path) -> tuple[list[Entry], list[Problem]]:
    """Compare what's in the source directory with the target directory

    Directories missing in the target are one entry, regardless of what's in them.
    Companions aren't listed, they go where their files go.
    """
    entries: list[Entry] = []
    problems: list[Problem] = []
    try:
        paths = sorted(source.iterdir())
        names = {path.name for path in (*paths, *target.iterdir())}
        paths = [path for path in paths if not is_companion(path)]
        # Ordinary files named like companions go last, or they'd block their namesakes
        paths.sort(key=lambda path: path.name.startswith("._"))
    except OSError as e:
        return [], [Problem(source, str(e))]
    siblings = frozenset(names)

    for path in paths:
        if path.name == FINDER_FILE:
            continue
        other = target / path.name
        if path.is_symlink() or other.is_symlink():
            # Relative links would stop working, and a link in the target may lead
            # back to the source, which would then look like its own duplicate
            problems.append(Problem(path, "a link, here or in the target directory"))
        elif not os.path.lexists(other) and os.path.lexists(companion_path(other)):
            # On exFAT, the move would overwrite it
            name = companion_path(other).name
            problems.append(Problem(path, f"the target has {name} without the file"))
        elif not os.path.lexists(other):
            entries.append(Entry(path, other, State.MISSING))
        elif path.is_dir() and other.is_dir():
            nested_entries, nested_problems = compare(path, other)
            entries.extend(nested_entries)
            problems.extend(nested_problems)
        elif path.is_file() and other.is_file():
            try:
                same = filecmp.cmp(path, other, shallow=False)
            except OSError as e:
                problems.append(Problem(path, str(e)))
                continue
            state = State.IDENTICAL if same else State.DIFFERENT
            entries.append(Entry(path, other, state, siblings))
        else:
            problems.append(Problem(path, "not the same kind as in the target"))
    return entries, problems


def find_locked(entries: list[Entry]) -> list[Problem]:
    """Find directories which don't allow moving files out of them or into them"""
    parents = {
        parent
        for entry in entries
        if entry.state is not State.IDENTICAL
        for parent in (entry.source.parent, entry.target.parent)
    }
    return [
        Problem(parent, "not writable")
        for parent in sorted(parents)
        if not os.access(parent, os.W_OK | os.X_OK)
    ]


def list_leftovers(directory: Path) -> set[Path]:
    """List files left in the directory, except for those nobody would miss"""

    def fail(error: OSError) -> None:
        raise error

    return {
        root / name
        for root, dirs, files in directory.walk(on_error=fail)
        for name in (*files, *(name for name in dirs if (root / name).is_symlink()))
        if name != FINDER_FILE and not is_companion(root / name)
    }


def is_companion(path: Path) -> bool:
    """Tell if the file only keeps metadata of another file next to it"""
    owner = path.with_name(path.name.removeprefix("._"))
    if not path.name.startswith("._") or not os.path.lexists(owner):
        return False
    if path.is_symlink() or not path.is_file():
        return False
    with path.open("rb") as file:
        return file.read(len(COMPANION_MAGIC)) == COMPANION_MAGIC


def move_with_companion(move: Move) -> None:
    """Move the file and its companion, without overwriting anything"""
    source, target = companion_path(move.source), companion_path(move.target)
    has_companion = is_companion(source)
    move_safely(move.source, move.target)
    # On exFAT, macOS has already moved it together with the file
    if has_companion and os.path.lexists(source):
        move_safely(source, target)


def move_safely(source: Path, target: Path) -> None:
    """Move the file, unless there's something in its place

    Renaming would overwrite it, and that can't be undone.
    """
    for path in (target, companion_path(target)):
        if os.path.lexists(path):
            raise FileExistsError(f"{path} already exists")
    source.rename(target)
