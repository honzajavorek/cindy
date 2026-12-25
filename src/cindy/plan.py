"""Decides what happens to each file, without touching any of them"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import tzinfo
from pathlib import Path

from cindy.dates import find_date_taken

# How warnings of exiftool start if the file is incomplete. Other warnings are common
# in healthy files
DAMAGE_WARNINGS = (
    "JPEG format error",
    "Truncated ",
    "Unknown trailer with truncated 'mdat'",
)


@dataclass(frozen=True, slots=True)
class Move:
    """A file to be moved"""

    source: Path
    target: Path
    date_origin: str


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
            skipped.append(Problem(path, "not a photo or video"))
            continue
        if error:
            failures.append(Problem(path, error))
            continue

        kind = metadata["MIMEType"].partition("/")[0]
        if kind not in {"image", "video"}:
            skipped.append(Problem(path, "not a photo or video"))
            continue

        warning = metadata.get("Warning", "")
        if warning.startswith(DAMAGE_WARNINGS):
            failures.append(Problem(path, warning))
            continue

        try:
            taken = find_date_taken(
                metadata, is_video=kind == "video", timezone=timezone
            )
        except ValueError as e:
            failures.append(Problem(path, str(e)))
            continue
        if taken is None:
            reason = f"no date taken ({warning})" if warning else "no date taken"
            skipped.append(Problem(path, reason))
            continue

        target = path.parent / taken.day.isoformat() / path.name
        moves.append(Move(path, target, taken.origin))

    return Plan(tuple(moves), tuple(skipped), tuple(failures))
