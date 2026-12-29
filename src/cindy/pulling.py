"""Downloads items from Apple Photos, and trashes those which are safely stored"""

import filecmp
import os
import time
from collections.abc import Iterable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from cindy import photos
from cindy.filedates import set_dates
from cindy.folders import move_safely
from cindy.journal import Journal
from cindy.pull import (
    Download,
    Item,
    choose_name,
    count_files,
    count_items,
    describe,
    find_trashable,
    find_versions,
    format_progress,
    format_size,
    is_rendering_of,
    is_temporary_name,
    keep_bursts_whole,
    measure_progress,
    temporary_name,
)
from cindy.trash import TrashError, move_to_trash


@dataclass(frozen=True, slots=True)
class Pulled:
    """A downloaded item, and where its files are, with the sizes they should have"""

    item: Item
    files: tuple[tuple[Path, int], ...]


def trash_leftovers(directory: Path, journal: Journal) -> None:
    """Move incomplete files of an interrupted run to the Trash"""
    for path in sorted(directory.iterdir()):
        if is_temporary_name(path.name) and path.is_file() and not path.is_symlink():
            journal.say(f"Trashing {path.name}, left from an interrupted run")
            move_to_trash(path)


def download_items(
    directory: Path, plans: Sequence[Sequence[Download]], journal: Journal
) -> list[Pulled]:
    """Download all files, and return the items which have all of them in place"""
    pending = [
        (download, directory / temporary_name(uuid4().hex))
        for plan in plans
        for download in plan
    ]
    files: dict[str, list[tuple[Path, int]]] = {}
    already: list[Path] = []
    jobs = [make_job(download, temporary) for download, temporary in pending]
    started = time.monotonic()

    def show_progress(files_done: int) -> None:
        progress = measure_progress(plans, files_done)
        journal.progress(format_progress(progress, time.monotonic() - started))

    if jobs:
        total = measure_progress(plans, 0)
        journal.say(
            f"Downloading {count_files(total.files)}, {format_size(total.bytes)}"
        )
        show_progress(0)
    try:
        # Closing stops the script, so that it doesn't write anymore
        with closing(photos.download(jobs, warn=journal.warn)) as results:
            for number, result in enumerate(results):
                download, temporary = pending[number]
                name = describe(download.item)
                journal.detail(
                    f"{result.status}: {download.name} ({download.size} bytes) of "
                    f"{name}, ID {download.item.id}"
                )
                if result.status == "no space":
                    journal.problem("Not enough free space, stopped downloading")
                    continue
                if result.status == "failed":
                    journal.problem(f"Problem with {name}: {result.reason}")
                else:
                    try:
                        path, was_there = keep_file(temporary, download)
                        size = path.stat().st_size
                    except OSError as e:
                        journal.problem(f"Problem with {name}: {e}")
                    else:
                        files.setdefault(download.item.id, []).append((path, size))
                        if was_there:
                            already.append(path)
                            journal.detail(f"Already there: {path.name}")
                        else:
                            journal.detail(f"Downloaded {path.name}")
                show_progress(number + 1)
    finally:
        journal.end_progress()
        trash_temporary((temporary for _, temporary in pending), journal)
    if jobs:
        report_downloaded(files, len(already), journal)
    return [
        Pulled(plan[0].item, tuple(files[plan[0].item.id]))
        for plan in plans
        if len(files.get(plan[0].item.id, [])) == len(plan)
    ]


def report_downloaded(
    files: Mapping[str, Sequence[tuple[Path, int]]], already: int, journal: Journal
) -> None:
    """Sum up the files which are in place"""
    sizes = [size for of_item in files.values() for _, size in of_item]
    summary = f"Downloaded {count_files(len(sizes))}, {format_size(sum(sizes))}"
    if already:
        summary += f", {already} of them already there"
    journal.say(summary)


def make_job(download: Download, path: Path) -> photos.Job:
    """Ask the script to download the file to the path"""
    resource = download.resource
    return photos.Job(
        download.item.id,
        resource.index,
        resource.name,
        resource.kind,
        download.size,
        str(path),
        download.rendered,
    )


def keep_file(temporary: Path, download: Download) -> tuple[Path, bool]:
    """Give the downloaded file its name, or find the one already there

    Also says whether it was already there. That's an identical file, or for a
    rendering one from an earlier run.
    """
    size = temporary.stat().st_size
    if download.rendered:
        if not size:
            raise OSError("the export is empty")
    elif size != download.size:
        raise OSError(f"got {size} of {download.size} bytes")
    set_dates(temporary, download.item.taken)
    directory = temporary.parent
    names = [path.name for path in directory.iterdir()]
    for name in find_versions(download.name, names):
        path = directory / name
        if (
            not path.is_symlink()
            and path.is_file()
            and is_same(path, temporary, download)
        ):
            return path, True
    path = directory / choose_name(download.name, names)
    move_safely(temporary, path)
    return path, False


def is_same(path: Path, temporary: Path, download: Download) -> bool:
    """Tell whether the file can be used instead of the downloaded one"""
    if download.rendered:
        info = path.stat()
        return is_rendering_of(info.st_size, info.st_mtime, download.item.taken)
    return filecmp.cmp(path, temporary, shallow=False)


def trash_temporary(paths: Iterable[Path], journal: Journal) -> None:
    """Move files which didn't get their names to the Trash"""
    for path in paths:
        if os.path.lexists(path):
            journal.detail(f"Trashing the unused download {path.name}")
            try:
                move_to_trash(path)
            except TrashError as e:
                journal.problem(str(e))


def trash_pulled(done: Sequence[Pulled], journal: Journal) -> None:
    """Move downloaded items to Recently Deleted, if it's still safe"""
    if not done:
        return
    journal.say("Checking the downloaded items in Apple Photos before trashing")
    try:
        current = photos.look_up((pulled.item.id for pulled in done), warn=journal.warn)
        ready, kept = keep_bursts_whole(find_ready(done, current, journal), current)
        for shot in kept:
            journal.problem(
                f"Problem with the burst of {describe(shot)}: kept whole in Apple "
                "Photos, not all of its shots are safely downloaded"
            )
        if not ready:
            return
        journal.say(
            f"Moving {count_items(len(ready))} to Recently Deleted in Apple Photos, "
            "macOS asks you to confirm it"
        )
        for item in ready:
            journal.detail(f"To be trashed: {describe(item)}, ID {item.id}")
        if photos.trash((item.id for item in ready), warn=journal.warn):
            journal.say(f"Moved {count_items(len(ready))} to Recently Deleted")
        else:
            journal.problem("Nothing was trashed, you declined it in macOS")
    except photos.PhotosError as e:
        journal.problem(f"Nothing was trashed: {e}")


def find_ready(
    done: Sequence[Pulled], current: Iterable[Item], journal: Journal
) -> list[Item]:
    """Choose items which haven't changed, and whose files are still in place"""
    same = {item.id for item in find_trashable((each.item for each in done), current)}
    ready: list[Item] = []
    for pulled in done:
        name = describe(pulled.item)
        if pulled.item.id not in same:
            journal.problem(f"Problem with {name}: changed or gone in Apple Photos")
            continue
        wrong = [path for path, size in pulled.files if not is_file_of(path, size)]
        if wrong:
            journal.problem(
                f"Problem with {name}: {wrong[0].name} is missing or has a wrong size"
            )
            continue
        ready.append(pulled.item)
    return ready


def is_file_of(path: Path, size: int) -> bool:
    """Tell whether there's a file of the size, not a link"""
    return not path.is_symlink() and path.is_file() and path.stat().st_size == size
