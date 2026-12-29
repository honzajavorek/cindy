"""Moves files to the Trash"""

import os
import shutil
import subprocess
from pathlib import Path

# Part of macOS 15 and newer. The full path, so that another trash isn't picked
COMMAND = ("/usr/bin/trash",)


class TrashError(Exception):
    """The Trash isn't there, or it refused the file"""


def check_trash() -> None:
    """Raise an error if there's no command for moving to the Trash"""
    if not shutil.which(COMMAND[0]):
        raise TrashError(f"Needs {COMMAND[0]}, which is a part of macOS 15 and newer")


def move_to_trash(path: Path) -> None:
    """Move the file or the whole directory to the Trash"""
    # Absolute, so that a name can't be taken for an option
    path = path.resolve()
    # In a session of its own, so that Ctrl+C can't stop it halfway
    result = subprocess.run(  # noqa: S603
        [*COMMAND, str(path)], capture_output=True, check=False, start_new_session=True
    )
    if result.returncode != 0 or os.path.lexists(path):
        reason = os.fsdecode(result.stderr).strip() or "it's still there"
        raise TrashError(f"Could not move {path} to the Trash: {reason}")
