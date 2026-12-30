"""Finds out which apps saved files, as noted by macOS"""

import os
import re
import subprocess
from collections.abc import Sequence
from itertools import batched
from pathlib import Path

# Part of macOS. The full path, so that another xattr on the path isn't picked
COMMAND = ("/usr/bin/xattr",)

QUARANTINE = "com.apple.quarantine"
# ID of the app which saved the file to Apple Photos
CREATOR = "com.apple.assetsd.creatorBundleID"

VALUES = {
    # Flags, time, the app, and an ID of the download, which may be empty
    QUARANTINE: re.compile(r"[0-9a-f]{4};[0-9a-f]{8};([^;\n]*);[0-9A-Fa-f-]*\n"),
    CREATOR: re.compile(r"([a-zA-Z0-9.-]+)\n"),
}

# Large batches could exceed the system's limit on the length of a command
BATCH_SIZE = 500


def read_apps(paths: Sequence[Path], *, attribute: str = QUARANTINE) -> dict[Path, str]:
    """Read names of the apps which saved the files, if macOS noted them"""
    apps: dict[Path, str] = {}
    for batch in batched(paths, BATCH_SIZE, strict=False):
        apps |= run_xattr(batch, attribute=attribute)
    return apps


def run_xattr(paths: Sequence[Path], *, attribute: str = QUARANTINE) -> dict[Path, str]:
    """Run xattr once on all the files and parse what it prints"""
    # Exits with code 1 if any file lacks the attribute, so stderr is checked instead.
    # With -v, names are printed even if there's just one file
    result = subprocess.run(  # noqa: S603
        [*COMMAND, "-p", "-v", attribute, "--", *map(str, paths)],
        capture_output=True,
        check=False,
    )
    return parse_output(
        os.fsdecode(result.stdout),
        os.fsdecode(result.stderr),
        paths,
        attribute=attribute,
    )


def parse_output(
    stdout: str, stderr: str, paths: Sequence[Path], *, attribute: str = QUARANTINE
) -> dict[Path, str]:
    """Parse the output of xattr, making sure it accounts for every file

    Names are printed as they are, even with newlines, so it can't be split to lines.
    Both outputs keep the order of the files.
    """
    apps: dict[Path, str] = {}
    position = 0
    missing = ""
    for path in paths:
        prefix = f"{path}: "
        if not stdout.startswith(prefix, position):
            missing += f"xattr: {path}: No such xattr: {attribute}\n"
            continue
        match = VALUES[attribute].match(stdout, position + len(prefix))
        if not match:
            raise RuntimeError(f"Unexpected output of xattr: {stdout[position:]!r}")
        apps[path] = match[1]
        position = match.end()
    if position != len(stdout):
        raise RuntimeError(f"Unexpected output of xattr: {stdout[position:]!r}")
    if stderr != missing:
        raise RuntimeError(f"xattr failed: {stderr.strip()}")
    return apps
