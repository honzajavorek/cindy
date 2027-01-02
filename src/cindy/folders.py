"""Compares directories to be merged"""

import ctypes
import filecmp
import os
import stat
from collections.abc import Callable, Iterable, Iterator, Sequence
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from pathlib import Path

from cindy.merge import Entry, Found, Kind, State, companion_path, decide
from cindy.plan import Problem
from cindy.pull import is_log_name, is_temporary_name
from cindy.todo import File, Match

# Only remembers how Finder shows the directory
FINDER_FILE = ".DS_Store"

# The first bytes of files where macOS keeps metadata of other files
COMPANION_MAGIC = bytes.fromhex("00051607")

# Neither the owner nor the system can move a file with any of these
LOCK_FLAGS = stat.UF_IMMUTABLE | stat.UF_APPEND | stat.SF_IMMUTABLE | stat.SF_APPEND


def find_overlap(source: Path, target: Path) -> str | None:
    """Explain how the directories overlap, or return None if they're separate

    Asks the file system, because paths can differ in case and still be the same.
    """
    source, target = source.resolve(), target.resolve()
    if source.samefile(target):
        return "Both are the same directory"
    if any(parent.samefile(source) for parent in target.parents):
        return f"{target} is inside {source}"
    if any(parent.samefile(target) for parent in source.parents):
        return f"{source} is inside {target}"
    return None


def merge_problem(source: Path, target: Path) -> str | None:
    """Check for separate directories on the same disk"""
    overlap = find_overlap(source, target)
    if overlap:
        return overlap
    if source.stat().st_dev != target.stat().st_dev:
        # Copying would lose some metadata, e.g. the date of creation or Finder tags
        return "Each is on a different disk, and Cindy only moves files, never copies"
    return None


def skip_reason(path: Path, mode: int) -> str | None:
    """Explain why sort and todo leave an entry alone"""
    if path.name.startswith("."):
        return "hidden"
    if stat.S_ISLNK(mode):
        return "a link"
    if not stat.S_ISREG(mode):
        return "not a file"
    if is_temporary_name(path.name):
        return "an incomplete download of cindy pull"
    if is_log_name(path.name):
        return "a log of cindy pull"
    return None


def scan_collection(root: Path) -> tuple[list[File], list[Path]]:
    """Inventory the visible files without opening them or following links

    Returns also the directories inside of the root which were scanned.
    """
    files = []
    directories = []
    pending = [root]
    while pending:
        for path in sorted(pending.pop().iterdir()):
            if path.name.startswith("."):
                continue
            info = path.lstat()
            if stat.S_ISDIR(info.st_mode):
                pending.append(path)
                directories.append(path)
            elif not skip_reason(path, info.st_mode):
                files.append(File(path, info.st_size, is_offloaded(info)))
    return files, directories


@dataclass(frozen=True, slots=True)
class Salad:
    """What's in the directory to be checked by todo, at any depth"""

    files: list[File]
    directories: list[Path]
    # As scanned, so that a directory replaced meanwhile can be told apart
    identities: dict[Path, os.stat_result]
    problems: list[Problem]


def scan_salad(root: Path, outputs: Sequence[Path], *, compare_bytes: bool) -> Salad:
    """Inventory the salad and report everything which todo doesn't expect there

    Doesn't follow links or go into hidden directories, and leaves out the outputs.
    Reading companions downloads them from iCloud only with compare_bytes.
    """
    # The disk may ignore case, so names don't tell which directories are the outputs
    earlier = [output.lstat() for output in outputs if os.path.lexists(output)]
    files: list[File] = []
    directories: dict[Path, os.stat_result] = {}
    problems: list[Problem] = []
    pending = [root]
    while pending:
        parent = pending.pop()
        for path in parent.iterdir():
            info = path.lstat()
            is_directory = stat.S_ISDIR(info.st_mode)
            if (
                is_directory
                and parent == root
                and any(os.path.samestat(info, output) for output in earlier)
            ):
                continue
            if is_directory and not path.name.startswith("."):
                directories[path] = info
                pending.append(path)
            elif (path.name == FINDER_FILE and stat.S_ISREG(info.st_mode)) or (
                has_owner(path) and reads_as_companion(path, download=compare_bytes)
            ):
                continue
            elif reason := skip_reason(path, info.st_mode):
                problems.append(Problem(path, reason))
            else:
                files.append(File(path, info.st_size, is_offloaded(info)))
    return Salad(
        sorted(files, key=lambda file: file.path),
        sorted(directories),
        directories,
        sorted(problems, key=lambda problem: problem.path),
    )


def reads_as_companion(path: Path, *, download: bool) -> bool:
    """Tell if the file is a companion, downloading it from iCloud only if allowed"""
    # Only around the reading, listing directories may need to download them
    with nullcontext() if download else prevent_downloads():
        return is_companion(path)


def leave_out_packages(salad: Salad, packages: set[Path]) -> Salad:
    """Make each package one problem, instead of whatever is inside of it"""

    def is_inside(path: Path) -> bool:
        return any(parent in packages for parent in path.parents)

    problems = [p for p in salad.problems if not is_inside(p.path)]
    problems.extend(
        Problem(package, "a package") for package in packages if not is_inside(package)
    )
    return Salad(
        [file for file in salad.files if not is_inside(file.path)],
        salad.directories,
        salad.identities,
        sorted(problems, key=lambda problem: problem.path),
    )


# sys/resource.h, for the current thread only
MATERIALIZE_DATALESS_FILES = 3
THREAD = 1
OFF = 1


@contextmanager
def prevent_downloads() -> Iterator[None]:
    """Keep macOS from downloading a file evicted after the inventory"""
    libc = ctypes.CDLL(None, use_errno=True)
    previous = libc.getiopolicy_np(MATERIALIZE_DATALESS_FILES, THREAD)
    if previous == -1:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))

    def set_policy(policy: int) -> None:
        if libc.setiopolicy_np(MATERIALIZE_DATALESS_FILES, THREAD, policy):
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error))

    set_policy(OFF)
    try:
        yield
    finally:
        set_policy(previous)


def same_bytes(source: Path, other: Path) -> bool:
    """Compare even large videos with bounded memory"""
    with source.open("rb") as left, other.open("rb") as right:
        while chunk := left.read(1024 * 1024):
            if chunk != right.read(len(chunk)):
                return False
        return not right.read(1)


def find_match(
    source: File, choices: Sequence[Match], *, compare_bytes: bool
) -> Match | None:
    """Check candidates in order, with downloads disabled by the caller by default"""
    for choice in choices:
        if not choice.by_bytes and not compare_bytes:
            return choice
        if same_bytes(source.path, choice.path):
            return Match(choice.path, by_bytes=True)
    return None


def compare(
    source: Path, target: Path, *, on_download: Callable[[Path], None] | None
) -> tuple[list[Entry], list[Problem]]:
    """Compare what's in the source directory with the target directory

    Directories missing in the target are one entry, regardless of what's in them.
    Companions aren't listed, they go where their files go. Files which are only in
    iCloud are downloaded if their size is the same, after calling on_download with the
    path in the source directory. Without it, their state is unknown.
    """
    entries: list[Entry] = []
    problems: list[Problem] = []
    try:
        paths = sorted(source.iterdir())
        names = {path.name for path in (*paths, *target.iterdir())}
        paths = [path for path in paths if not is_companion(path)]
    except OSError as e:
        return [], [Problem(source, str(e))]
    siblings = frozenset(names)

    for path in paths:
        if path.name == FINDER_FILE:
            continue
        other = target / path.name
        try:
            decision = decide(inspect(path, other, on_download=on_download))
        except OSError as e:
            problems.append(Problem(path, str(e)))
            continue
        if isinstance(decision, str):
            problems.append(Problem(path, decision))
        elif decision is State.NESTED:
            nested_entries, nested_problems = compare(
                path, other, on_download=on_download
            )
            entries.extend(nested_entries)
            problems.extend(nested_problems)
        else:
            entries.append(Entry(path, other, decision, siblings))
    return entries, problems


def inspect(
    path: Path, other: Path, *, on_download: Callable[[Path], None] | None
) -> Found:
    """Find out what's at both paths, reading the content only if both are files"""
    source, target = find_kind(path), find_kind(other)
    comparable = source is target is Kind.FILE and same_size(path, other)
    offloaded = comparable and (
        is_offloaded(path.lstat()) or is_offloaded(other.lstat())
    )
    unread = offloaded and on_download is None
    if offloaded and on_download:
        on_download(path)
    return Found(
        source,
        target,
        locked=is_locked(path),
        orphan=target is Kind.NOTHING and find_obstacle(other) is not None,
        impostor=is_impostor(path),
        same=comparable and not unread and filecmp.cmp(path, other, shallow=False),
        unread=unread,
    )


def same_size(path: Path, other: Path) -> bool:
    """Tell if the files have the same size, without reading them"""
    return path.lstat().st_size == other.lstat().st_size


def is_offloaded(info: os.stat_result) -> bool:
    """Tell if the content of the file is only in iCloud"""
    return bool(info.st_flags & stat.SF_DATALESS)


def find_kind(path: Path) -> Kind:
    """Find out what's at the path, without following a link"""
    if path.is_symlink():
        return Kind.LINK
    if path.is_dir():
        return Kind.DIRECTORY
    if path.is_file():
        return Kind.FILE
    return Kind.OTHER if os.path.lexists(path) else Kind.NOTHING


def is_locked(path: Path) -> bool:
    """Tell if the file or directory can't be moved, e.g. it's locked in Finder"""
    info = path.lstat()
    has_lock = bool(info.st_flags & LOCK_FLAGS)
    # Moving a directory elsewhere changes the link to its parent inside of it
    return has_lock or (
        stat.S_ISDIR(info.st_mode) and not os.access(path, os.W_OK | os.X_OK)
    )


def find_locked(source: Path, entries: Iterable[Entry]) -> list[Problem]:
    """Find directories which don't allow moving files out of them or into them

    The source directory itself has to be movable to the Trash.
    """
    source = source.resolve()
    parents = {source, source.parent} | {
        parent.resolve()
        for entry in entries
        if entry.state is not State.IDENTICAL
        for parent in (entry.source.parent, entry.target.parent)
    }
    return [
        Problem(parent, "locked or not writable")
        for parent in sorted(parents)
        if is_locked(parent)
    ]


def list_leftovers(directory: Path) -> set[Path]:
    """List files left in the directory, except for those nobody would miss"""

    def fail(error: OSError) -> None:
        raise error

    return {
        root / name
        for root, _, files in directory.walk(on_error=fail)
        for name in files
        if name != FINDER_FILE and not is_companion(root / name)
    }


def has_owner(path: Path) -> bool:
    """Tell if the name is of a companion of another file next to it"""
    owner_name = path.name.removeprefix("._")
    return owner_name not in {"", path.name} and os.path.lexists(
        path.parent / owner_name
    )


def is_impostor(path: Path) -> bool:
    """Tell if the file is only named like a companion of another file next to it"""
    return os.path.lexists(path) and has_owner(path) and not is_companion(path)


def is_companion(path: Path) -> bool:
    """Tell if the file only keeps metadata of another file next to it"""
    if not has_owner(path):
        return False
    if path.is_symlink() or not path.is_file():
        return False
    with path.open("rb") as file:
        return file.read(len(COMPANION_MAGIC)) == COMPANION_MAGIC


def unhide(path: Path) -> None:
    """Clear the flag which hides the file in Finder, if it has it"""
    flags = path.lstat().st_flags
    if flags & stat.UF_HIDDEN:
        os.chflags(path, flags & ~stat.UF_HIDDEN, follow_symlinks=False)


def move_safely(source: Path, target: Path) -> None:
    """Move the file, unless there's something in its place

    Renaming would overwrite it, and that can't be undone.
    """
    obstacle = find_obstacle(target)
    if obstacle:
        raise FileExistsError(f"{obstacle} already exists")
    source.rename(target)


def find_obstacle(target: Path) -> Path | None:
    """Find what would be overwritten by moving a file to the target path"""
    for path in (target, companion_path(target)):
        if os.path.lexists(path):
            return path
    return None
