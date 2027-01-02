"""Choose possible copies in a collection and summarize the matches"""

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path

from cindy.merge import name_key
from cindy.pull import count_files


@dataclass(frozen=True, slots=True)
class File:
    """A file's logical size and whether reading it would require a download"""

    path: Path
    size: int
    offloaded: bool


@dataclass(frozen=True, slots=True)
class Match:
    """A possible copy and how to check it"""

    path: Path
    by_bytes: bool


def index_files(files: Iterable[File]) -> dict[int, list[File]]:
    """Group collection files by logical size"""
    index: dict[int, list[File]] = {}
    for file in files:
        index.setdefault(file.size, []).append(file)
    return index


def _copy_name(path: Path) -> str:
    """Ignore Cindy's numbering and burst marker, keeping edits and extensions"""
    stem = re.sub(r"(?: \([0-9]+\))+$", "", name_key(path.stem))
    stem = re.sub(r" \(burst\)(?= \(edited\)$|$)", "", stem)
    return stem + name_key(path.suffix)


def candidates(
    source: File, bucket: Sequence[File], *, compare_bytes: bool
) -> list[Match]:
    """Try local copies first, then offloaded files by metadata or bytes"""
    local = []
    offloaded = []
    name = _copy_name(source.path)
    for file in bucket:
        if file.size != source.size:
            continue
        if not (source.offloaded or file.offloaded):
            local.append(Match(file.path, by_bytes=True))
        elif compare_bytes or _copy_name(file.path) == name:
            offloaded.append(Match(file.path, by_bytes=compare_bytes))
    return local + offloaded


def summary(matches: Sequence[Match | None]) -> str:
    """Count files by how they matched and how many still need sorting"""
    todo = matches.count(None)
    done = len(matches) - todo
    by_bytes = sum(match.by_bytes for match in matches if match is not None)
    by_metadata = done - by_bytes
    details = []
    if by_bytes:
        details.append(f"{by_bytes} by bytes")
    if by_metadata:
        details.append(f"{by_metadata} by metadata")
    evidence = f" ({', '.join(details)})" if details else ""
    return f"Done: {count_files(done)}{evidence}\nTodo: {count_files(todo)}"
