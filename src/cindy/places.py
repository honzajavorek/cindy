"""Decides where it's safe to sort files, without touching any of them"""

from collections.abc import Iterable
from pathlib import Path

PHOTOS_WORD = "foto"


def is_allowed(directory: Path, allowed_dirs: Iterable[Path]) -> bool:
    """Tell if files in the directory can be sorted without a confirmation

    All paths must be absolute, with links resolved.
    """
    return any(directory.is_relative_to(allowed) for allowed in allowed_dirs) or any(
        PHOTOS_WORD in part.casefold() for part in directory.parts
    )
