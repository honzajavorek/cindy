"""Downloads items from Apple Photos, and trashes those which are safely stored"""

import filecmp
import os
import stat
import time
from collections.abc import Collection, Iterable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

from cindy import photos
from cindy.filedates import set_dates
from cindy.folders import move_safely, unhide
from cindy.journal import Journal
from cindy.pull import (
    Download,
    Item,
    choose_name,
    count_files,
    count_items,
    describe,
    find_present,
    find_trashable,
    find_versions,
    format_progress,
    format_size,
    is_dated_as,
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
    directory: Path,
    plans: Sequence[Sequence[Download]],
    journal: Journal,
    *,
    compare_bytes: bool,
) -> list[Pulled]:
    """Download the files, and return the items which have all of them in place

    Files which are there already aren't downloaded, unless their bytes are compared.
    """
    downloads = [download for plan in plans for download in plan]
    present = {} if compare_bytes else find_present(downloads, scan_files(directory))
    files = use_present(directory, downloads, present, journal)
    pending: dict[photos.Job, tuple[int, Download, Path]] = {}
    for number, download in enumerate(downloads):
        if number not in present:
            temporary = directory / temporary_name(uuid4().hex)
            job = make_job(download, temporary)
            pending[job] = number, download, temporary
    jobs = list(pending)
    done = set(present)
    saved: list[int] = []
    already = 0
    started = time.monotonic()

    def show_progress() -> None:
        progress = measure_progress(plans, done, present.keys())
        journal.progress(format_progress(progress, time.monotonic() - started))

    if jobs:
        size = sum(job.size for job in jobs)
        journal.say(f"Downloading {count_files(len(jobs))}, {format_size(size)}")
        show_progress()
    try:
        # Closing stops the script, so that it doesn't write anymore
        with closing(photos.download(jobs, warn=journal.warn)) as results:
            # Gives a result of each job, as they finish
            for result in results:
                number, download, temporary = pending[result.job]
                journal.detail(
                    f"{result.status}: {download.name} ({download.size} bytes) of "
                    f"{describe(download.item)}, ID {download.item.id}"
                )
                kept = receive(result, download, temporary, present.values(), journal)
                if kept:
                    path, size, was_there = kept
                    files.setdefault(download.item.id, []).append((path, size))
                    if was_there:
                        already += 1
                    else:
                        saved.append(size)
                if result.status != "no space":
                    done.add(number)
                    show_progress()
    finally:
        journal.end_progress()
        trash_temporary((temporary for _, _, temporary in pending.values()), journal)
    if jobs:
        report_downloaded(saved, already, journal)
    return [
        Pulled(plan[0].item, tuple(files[plan[0].item.id]))
        for plan in plans
        if len(files.get(plan[0].item.id, [])) == len(plan)
    ]


def use_present(
    directory: Path,
    downloads: Sequence[Download],
    present: Mapping[int, str],
    journal: Journal,
) -> dict[str, list[tuple[Path, int]]]:
    """Count the files which are there for their items, and say how many there are"""
    files: dict[str, list[tuple[Path, int]]] = {}
    for number, name in present.items():
        download = downloads[number]
        path = directory / name
        unhide(path)
        files.setdefault(download.item.id, []).append((path, path.stat().st_size))
        journal.detail(
            f"Already there: {name}, not downloaded, of {describe(download.item)}, "
            f"ID {download.item.id}"
        )
    if present:
        verb, pronoun = ("is", "it") if len(present) == 1 else ("are", "them")
        journal.say(
            f"{count_files(len(present))} {verb} already there, "
            f"not downloading {pronoun}"
        )
    return files


def receive(
    result: photos.Result,
    download: Download,
    temporary: Path,
    claimed: Collection[str],
    journal: Journal,
) -> tuple[Path, int, bool] | None:
    """Put the downloaded file in place, or report why it can't be done

    Returns its path, size, and whether it was there already.
    """
    name = describe(download.item)
    if result.status == "no space":
        journal.problem("Not enough free space, stopped downloading")
    elif result.status == "failed":
        journal.problem(f"Problem with {name}: {result.reason}")
    else:
        try:
            path, was_there = keep_file(temporary, download, claimed)
            size = path.stat().st_size
        except OSError as e:
            journal.problem(f"Problem with {name}: {e}")
        else:
            journal.detail(
                f"Already there: {path.name}"
                if was_there
                else f"Downloaded {path.name}"
            )
            return path, size, was_there
    return None


def scan_files(directory: Path) -> dict[str, tuple[int, float]]:
    """Get the size and the date of modification of each file, not of links"""
    files: dict[str, tuple[int, float]] = {}
    for path in directory.iterdir():
        info = path.lstat()
        if stat.S_ISREG(info.st_mode):
            files[path.name] = (info.st_size, info.st_mtime)
    return files


def report_downloaded(sizes: Sequence[int], already: int, journal: Journal) -> None:
    """Sum up the new files, and how many turned out to be there already"""
    summary = f"Downloaded {count_files(len(sizes))}, {format_size(sum(sizes))}"
    if already:
        summary += f", {already} already there"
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


def keep_file(
    temporary: Path, download: Download, claimed: Collection[str]
) -> tuple[Path, bool]:
    """Give the downloaded file its name, or find the one already there

    Also says whether it was already there. That's an identical file, or for a
    rendering one from an earlier run. The claimed names stand for other files.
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
    for name in find_versions(download.name, set(names) - set(claimed)):
        path = directory / name
        if (
            not path.is_symlink()
            and path.is_file()
            and is_same(path, temporary, download)
        ):
            unhide(path)
            return path, True
    path = directory / choose_name(download.name, names)
    move_safely(temporary, path)
    unhide(path)
    return path, False


def is_same(path: Path, temporary: Path, download: Download) -> bool:
    """Tell whether the file can be used instead of the downloaded one"""
    if download.rendered:
        info = path.stat()
        return is_dated_as(info.st_size, info.st_mtime, download.item.taken)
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
