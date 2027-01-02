"""Finds directories which macOS treats as packages, such as apps and rtfd files"""

import json
import subprocess
from collections.abc import Sequence
from pathlib import Path

SCRIPT = Path(__file__).with_name("packages.js")

COMMAND = ("/usr/bin/osascript", "-l", "JavaScript", str(SCRIPT))


def find_packages(directories: Sequence[Path]) -> set[Path]:
    """Return the directories macOS treats as packages, raise if it can't tell"""
    if not directories:
        return set()
    result = subprocess.run(  # noqa: S603
        COMMAND,
        input=json.dumps([str(directory) for directory in directories]),
        capture_output=True,
        check=False,
        encoding="utf-8",
    )
    if result.returncode != 0:
        raise OSError(result.stderr.strip() or "osascript failed")
    return {Path(path) for path in json.loads(result.stdout)}
