"""Reads metadata of files using exiftool"""

import json
import os
import subprocess
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from itertools import batched
from math import ceil
from pathlib import Path

# Don't add -fast2 to speed things up, it loses dates of videos. Don't add
# FileCreateDate, exiftool starts another process for each file to get it
TAGS = (
    "Error",
    "Warning",
    "MIMEType",
    "CreationDate",
    "CreateDate",
    "DateTimeOriginal",
    "UserComment",
    "FileModifyDate",
)

# Healthy files often have harmless warnings. Exiftool returns only the first warning
# of each file, so it has to ignore those, otherwise they could hide the damage
DAMAGE_WARNINGS = (
    "JPEG format error",
    "Truncated ",
    "Unknown trailer with truncated 'mdat'",
)
IGNORED_WARNINGS = f"^(?!{'|'.join(DAMAGE_WARNINGS)})"

# Starting exiftool is slow, reading a file is fast, so small batches don't pay off.
# Large ones could exceed the system's limit on the length of a command
MIN_BATCH_SIZE = 20
MAX_BATCH_SIZE = 500


def read_metadata(paths: Sequence[Path]) -> dict[Path, dict[str, str]]:
    """Read tags of the files, running exiftool on several batches at once"""
    # More workers than cores, as they also wait for the disk
    workers = (os.process_cpu_count() or 1) + 4
    batches = list(batched(paths, get_batch_size(len(paths), workers), strict=False))
    metadata: dict[Path, dict[str, str]] = {}
    with ThreadPoolExecutor(workers) as executor:
        outputs = executor.map(run_exiftool, batches)
        for batch, output in zip(batches, outputs, strict=True):
            metadata |= parse_output(output, batch)
    return metadata


def get_batch_size(files_count: int, workers: int) -> int:
    """Split files evenly among workers, within reasonable limits"""
    return min(max(ceil(files_count / workers), MIN_BATCH_SIZE), MAX_BATCH_SIZE)


def run_exiftool(paths: Sequence[Path]) -> str:
    """Run exiftool and return the JSON it prints"""
    tags = [f"-{tag}" for tag in TAGS]
    result = subprocess.run(  # noqa: S603
        [  # noqa: S607
            "exiftool",
            "-json",
            *("-api", f"NoWarning={IGNORED_WARNINGS}"),
            *tags,
            "--",
            *map(str, paths),
        ],
        capture_output=True,
        check=False,
        encoding="utf-8",
    )
    # Code 1 with output is fine, it means some of the files have the Error tag
    if result.returncode not in {0, 1} or not result.stdout:
        raise RuntimeError(
            f"exiftool failed with code {result.returncode}: {result.stderr.strip()}"
        )
    return result.stdout


def parse_output(output: str, paths: Sequence[Path]) -> dict[Path, dict[str, str]]:
    """Parse exiftool's JSON, making sure it covers exactly the given files"""
    metadata: dict[Path, dict[str, str]] = {}
    # Values that look like numbers aren't quoted, e.g. if a date is just a year
    for item in json.loads(output, parse_int=str, parse_float=str):
        path = Path(item.pop("SourceFile"))
        for tag, value in item.items():
            if not isinstance(value, str):
                raise TypeError(f"Unexpected value of {tag} in {path}: {value!r}")
        metadata[path] = item
    if metadata.keys() != set(paths):
        differing = sorted(map(str, metadata.keys() ^ set(paths)))
        raise ValueError(f"exiftool returned different files than asked: {differing}")
    return metadata
