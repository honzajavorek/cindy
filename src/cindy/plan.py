"""Decides what happens to each file, without touching any of them"""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import tzinfo
from pathlib import Path

from cindy.dates import find_date_taken

SCREENSHOTS_DIR = "screenshots"
AUDIO_DIR = "audio"
FILES_DIR = "files"

# Browsers name screenshots like this, but don't mark them in metadata
SCREENSHOT_NAME = re.compile(r"Screenshot \d{4}-\d{2}-\d{2} at \d{2}-\d{2}-\d{2}\b")


@dataclass(frozen=True, slots=True)
class Move:
    """A file to be moved"""

    source: Path
    target: Path
    reason: str


@dataclass(frozen=True, slots=True)
class Problem:
    """A file that won't be moved, and why"""

    path: Path
    reason: str


@dataclass(frozen=True, slots=True)
class Plan:
    """What to do with the files

    Skipped files are left alone on purpose. Any failure means nothing should be moved.
    """

    moves: tuple[Move, ...]
    skipped: tuple[Problem, ...]
    failures: tuple[Problem, ...]


def plan_moves(
    files: Mapping[Path, Mapping[str, str]], *, timezone: tzinfo | None = None
) -> Plan:
    """Plan where to move files, based on their metadata"""
    moves: list[Move] = []
    skipped: list[Problem] = []
    failures: list[Problem] = []

    for path, metadata in files.items():
        error = metadata.get("Error")
        if error == "Unknown file type":
            moves.append(move_into(FILES_DIR, path, "unknown file type"))
            continue
        if error:
            failures.append(Problem(path, error))
            continue

        mime_type = metadata["MIMEType"]
        kind = mime_type.partition("/")[0]
        if kind not in {"image", "video"}:
            directory = AUDIO_DIR if kind == "audio" else FILES_DIR
            moves.append(move_into(directory, path, f"MIMEType {mime_type}"))
            continue

        # Only damage is reported as a warning, see exiftool.py
        warning = metadata.get("Warning")
        if warning:
            failures.append(Problem(path, warning))
            continue

        if kind == "image":
            reason = find_screenshot_reason(path.name, metadata)
            if reason:
                moves.append(move_into(SCREENSHOTS_DIR, path, reason))
                continue

        try:
            taken = find_date_taken(
                metadata, is_video=kind == "video", timezone=timezone
            )
        except ValueError as e:
            failures.append(Problem(path, str(e)))
            continue
        if taken is None:
            skipped.append(Problem(path, "no date taken"))
            continue

        moves.append(move_into(taken.day.isoformat(), path, taken.origin))

    return Plan(tuple(moves), tuple(skipped), tuple(failures))


def move_into(directory: str, path: Path, reason: str) -> Move:
    """Move the file to a directory next to it, keeping its name"""
    return Move(path, path.parent / directory / path.name, reason)


def find_screenshot_reason(name: str, metadata: Mapping[str, str]) -> str | None:
    """Explain why the image is a screenshot, or return None if it isn't"""
    # Written by macOS and iPhone
    if metadata.get("UserComment") == "Screenshot":
        return "UserComment Screenshot"
    if SCREENSHOT_NAME.match(name):
        return "the file name"
    return None
