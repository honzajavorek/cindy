"""Downloads items from Apple Photos, and trashes those which are safely stored"""

import filecmp
import os
from collections.abc import Iterable, Sequence
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

import click

from cindy import photos
from cindy.filedates import set_dates
from cindy.folders import move_safely
from cindy.pull import (
    Download,
    Item,
    choose_name,
    count_items,
    describe,
    find_trashable,
    find_versions,
    is_rendering_of,
    is_temporary_name,
    keep_bursts_whole,
    temporary_name,
)
from cindy.trash import TrashError, move_to_trash


@dataclass(frozen=True, slots=True)
class Pulled:
    """A downloaded item, and where its files are, with the sizes they should have"""

    item: Item
    files: tuple[tuple[Path, int], ...]


def trash_leftovers(directory: Path) -> None:
    """Move incomplete files of an interrupted run to the Trash"""
    for path in sorted(directory.iterdir()):
        if is_temporary_name(path.name) and path.is_file() and not path.is_symlink():
            click.echo(f"Trashing {path.name}, left from an interrupted run")
            move_to_trash(path)


def download_items(
    directory: Path, plans: Sequence[Sequence[Download]], problems: list[str]
) -> list[Pulled]:
    """Download all files, and return the items which have all of them in place"""
    pending = [
        (download, directory / temporary_name(uuid4().hex))
        for plan in plans
        for download in plan
    ]
    files: dict[str, list[tuple[Path, int]]] = {}
    jobs = [make_job(download, temporary) for download, temporary in pending]
    try:
        # Closing stops the script, so that it doesn't write anymore
        with closing(photos.download(jobs)) as results:
            for number, result in enumerate(results):
                download, temporary = pending[number]
                if result.status == "no space":
                    message = "Not enough free space, stopped downloading"
                    click.echo(message)
                    problems.append(message)
                    continue
                name = describe(download.item)
                if result.status == "failed":
                    problems.append(f"Problem with {name}: {result.reason}")
                    continue
                try:
                    path = keep_file(temporary, download)
                    size = path.stat().st_size
                except OSError as e:
                    problems.append(f"Problem with {name}: {e}")
                    continue
                files.setdefault(download.item.id, []).append((path, size))
    finally:
        trash_temporary((temporary for _, temporary in pending), problems)
    return [
        Pulled(plan[0].item, tuple(files[plan[0].item.id]))
        for plan in plans
        if len(files.get(plan[0].item.id, [])) == len(plan)
    ]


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


def keep_file(temporary: Path, download: Download) -> Path:
    """Give the downloaded file its name, or find the one already there

    Already there is an identical file, or for a rendering one from an earlier run.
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
            click.echo(f"Already there: {name}")
            return path
    path = directory / choose_name(download.name, names)
    move_safely(temporary, path)
    click.echo(f"Downloaded {path.name}")
    return path


def is_same(path: Path, temporary: Path, download: Download) -> bool:
    """Tell whether the file can be used instead of the downloaded one"""
    if download.rendered:
        info = path.stat()
        return is_rendering_of(info.st_size, info.st_mtime, download.item.taken)
    return filecmp.cmp(path, temporary, shallow=False)


def trash_temporary(paths: Iterable[Path], problems: list[str]) -> None:
    """Move files which didn't get their names to the Trash"""
    for path in paths:
        if os.path.lexists(path):
            try:
                move_to_trash(path)
            except TrashError as e:
                problems.append(str(e))


def trash_pulled(done: Sequence[Pulled], problems: list[str]) -> None:
    """Move downloaded items to Recently Deleted, if it's still safe"""
    if not done:
        return
    click.echo("Checking the downloaded items in Apple Photos before trashing")
    try:
        current = photos.look_up(pulled.item.id for pulled in done)
        ready, kept = keep_bursts_whole(find_ready(done, current, problems), current)
        problems.extend(
            f"Problem with the burst of {describe(shot)}: kept whole in Apple Photos, "
            "not all of its shots are safely downloaded"
            for shot in kept
        )
        if not ready:
            return
        click.echo(
            f"Moving {count_items(len(ready))} to Recently Deleted in Apple Photos, "
            "macOS asks you to confirm it"
        )
        if photos.trash(item.id for item in ready):
            click.echo(f"Moved {count_items(len(ready))} to Recently Deleted")
        else:
            problems.append("Nothing was trashed, you declined it in macOS")
    except photos.PhotosError as e:
        problems.append(f"Nothing was trashed: {e}")


def find_ready(
    done: Sequence[Pulled], current: Iterable[Item], problems: list[str]
) -> list[Item]:
    """Choose items which haven't changed, and whose files are still in place"""
    same = {item.id for item in find_trashable((each.item for each in done), current)}
    ready: list[Item] = []
    for pulled in done:
        name = describe(pulled.item)
        if pulled.item.id not in same:
            problems.append(f"Problem with {name}: changed or gone in Apple Photos")
            continue
        wrong = [path for path, size in pulled.files if not is_file_of(path, size)]
        if wrong:
            problems.append(
                f"Problem with {name}: {wrong[0].name} is missing or has a wrong size"
            )
            continue
        ready.append(pulled.item)
    return ready


def is_file_of(path: Path, size: int) -> bool:
    """Tell whether there's a file of the size, not a link"""
    return not path.is_symlink() and path.is_file() and path.stat().st_size == size
