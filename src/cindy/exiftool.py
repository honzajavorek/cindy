"""Reads metadata of files using exiftool"""

import json
import subprocess
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from itertools import batched
from pathlib import Path

# Don't add -fast2 to speed things up, it loses dates of videos
TAGS = (
    "Error",
    "MIMEType",
    "CreationDate",
    "CreateDate",
    "DateTimeOriginal",
)

# Starting exiftool is slow, reading a file is fast. With 600 photos on 10 cores,
# this was 29x faster than one file at a time and 3x faster than a single batch
BATCH_SIZE = 100


def read_metadata(paths: Sequence[Path]) -> dict[Path, dict[str, str]]:
    """Read tags of the files, running exiftool on several batches at once"""
    batches = list(batched(paths, BATCH_SIZE, strict=False))
    metadata: dict[Path, dict[str, str]] = {}
    with ThreadPoolExecutor() as executor:
        outputs = executor.map(run_exiftool, batches)
        for batch, output in zip(batches, outputs, strict=True):
            metadata |= parse_output(output, batch)
    return metadata


def run_exiftool(paths: Sequence[Path]) -> str:
    """Run exiftool and return the JSON it prints"""
    tags = [f"-{tag}" for tag in TAGS]
    result = subprocess.run(  # noqa: S603
        ["exiftool", "-json", *tags, "--", *map(str, paths)],  # noqa: S607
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
    for item in json.loads(output):
        path = Path(item.pop("SourceFile"))
        for tag, value in item.items():
            if not isinstance(value, str):
                raise TypeError(f"Unexpected value of {tag} in {path}: {value!r}")
        metadata[path] = item
    if metadata.keys() != set(paths):
        differing = sorted(map(str, metadata.keys() ^ set(paths)))
        raise ValueError(f"exiftool returned different files than asked: {differing}")
    return metadata
