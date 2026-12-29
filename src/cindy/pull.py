"""Decides what to pull from Apple Photos, without touching anything"""

import re
from collections import Counter
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from enum import IntEnum
from itertools import count
from math import ceil
from pathlib import Path

from cindy.merge import is_free, name_key, number_path


class ResourceKind(IntEnum):
    """PHAssetResourceType of PhotoKit"""

    PHOTO = 1
    VIDEO = 2
    AUDIO = 3
    ALTERNATE_PHOTO = 4
    FULL_SIZE_PHOTO = 5
    FULL_SIZE_VIDEO = 6
    ADJUSTMENT_DATA = 7
    ADJUSTMENT_BASE_PHOTO = 8
    PAIRED_VIDEO = 9
    FULL_SIZE_PAIRED_VIDEO = 10
    ADJUSTMENT_BASE_PAIRED_VIDEO = 11
    ADJUSTMENT_BASE_VIDEO = 12
    # Not in the public headers
    ADJUSTMENT_DATA_ENVELOPE = 16
    PHOTO_PROXY = 19


ORIGINALS = frozenset(
    {
        ResourceKind.PHOTO,
        ResourceKind.VIDEO,
        ResourceKind.AUDIO,
        ResourceKind.ALTERNATE_PHOTO,
        ResourceKind.PAIRED_VIDEO,
    }
)

# Edited versions, and the kinds of the originals they're named after
EDITED = {
    ResourceKind.FULL_SIZE_PHOTO: ResourceKind.PHOTO,
    ResourceKind.FULL_SIZE_VIDEO: ResourceKind.VIDEO,
    ResourceKind.FULL_SIZE_PAIRED_VIDEO: ResourceKind.PAIRED_VIDEO,
}

# Only Apple Photos can use these, to edit further or to revert
LEFT_OUT = frozenset(
    {
        ResourceKind.ADJUSTMENT_DATA,
        ResourceKind.ADJUSTMENT_DATA_ENVELOPE,
        ResourceKind.ADJUSTMENT_BASE_PHOTO,
        ResourceKind.ADJUSTMENT_BASE_PAIRED_VIDEO,
        ResourceKind.ADJUSTMENT_BASE_VIDEO,
    }
)


# Seconds, of dates on the coarsest disks, i.e. FAT
DATE_PRECISION = 2

# Of files being downloaded, exactly as temporary_name() makes them, or made them with
# a dot before
TEMPORARY_NAME = re.compile(r"\.?cindy-pull-[0-9a-f]{32}\.part")

# Of logs of pulls, exactly as log_name() and choose_name() make them
LOG_NAME = re.compile(
    r"cindy-pull \d{4}-\d{2}-\d{2} at \d{2}\.\d{2}\.\d{2}(?: \(\d+\))?\.log"
)

# Characters of the progress bar
BAR_WIDTH = 20

SECONDS_IN_MINUTE = 60


@dataclass(frozen=True, slots=True)
class Resource:
    """A file of an item in Apple Photos

    The kind is a ResourceKind, or a number Cindy doesn't know.
    """

    index: int
    kind: int
    name: str
    size: int | None


@dataclass(frozen=True, slots=True)
class Item:
    """A photo or a video in Apple Photos

    Slow motion is a video recorded with a high frame rate, which Apple Photos plays
    partly slowed down. Shots of one burst have the same burst ID. Apple Photos
    handles them as a unit: trashing the cover shot trashes all of them.
    """

    id: str
    taken: datetime
    changed: datetime
    resources: tuple[Resource, ...]
    burst: str | None
    slow_motion: bool


@dataclass(frozen=True, slots=True)
class Download:
    """A file to be downloaded, and the name to save it under

    A rendered one isn't a copy of the resource, but the slow motion version which
    Apple Photos makes of it. Its size isn't known, so the size is only an estimate.
    """

    item: Item
    resource: Resource
    name: str
    size: int
    rendered: bool = False


@dataclass(frozen=True, slots=True)
class Problem:
    """An item which won't be pulled, and why"""

    item: Item
    reason: str


@dataclass(frozen=True, slots=True)
class Progress:
    """How much of the downloading is done, out of how much"""

    files_done: int
    files: int
    items_done: int
    items: int
    bytes_done: int
    bytes: int
    # Of the done ones, which didn't need downloading
    skipped_bytes: int = 0


def find_cutoff(now: datetime, days: int) -> datetime:
    """Say since when items are pulled"""
    return now - timedelta(days=days)


def sort_oldest_first(items: Iterable[Item]) -> tuple[Item, ...]:
    """Order items by when they were taken"""
    return tuple(sorted(items, key=lambda item: item.taken))


def plan_downloads(item: Item) -> tuple[Download, ...] | Problem:
    """Plan which files of the item to download, or explain why it can't be done

    A problem with any file is a problem of the whole item, so that it isn't trashed.
    """
    kinds = {resource.kind for resource in item.resources}
    if not kinds & {ResourceKind.PHOTO, ResourceKind.VIDEO}:
        return Problem(item, "no photo or video")
    # Unedited slow motion has no full-size video, only the recipe of the slowdown
    renders = item.slow_motion and kinds == {
        ResourceKind.VIDEO,
        ResourceKind.ADJUSTMENT_DATA,
    }
    if kinds & LEFT_OUT and not kinds & EDITED.keys() and not renders:
        # Trashing the item would lose the edit
        return Problem(item, "adjusted, but without the edited version")
    downloads: list[Download] = []
    for resource in item.resources:
        if resource.kind in LEFT_OUT:
            continue
        download = plan_file(item, resource)
        if isinstance(download, Problem):
            return download
        downloads.append(download)
    if renders:
        downloads.extend(plan_rendering(video) for video in tuple(downloads))
    return tuple(downloads)


def plan_rendering(video: Download) -> Download:
    """Plan the slow motion version of the video, named as an edited one"""
    name = f"{Path(video.name).stem} (edited).MOV"
    return replace(video, name=name, rendered=True)


def plan_items(
    items: Iterable[Item],
) -> tuple[tuple[tuple[Download, ...], ...], tuple[Problem, ...]]:
    """Plan downloads of each item, and separately list the ones which can't be done"""
    plans: list[tuple[Download, ...]] = []
    problems: list[Problem] = []
    for item in items:
        planned = plan_downloads(item)
        if isinstance(planned, Problem):
            problems.append(planned)
        else:
            plans.append(planned)
    return tuple(plans), tuple(problems)


def plan_file(item: Item, resource: Resource) -> Download | Problem:
    """Plan how to download the file, or explain why it can't be saved"""
    if resource.kind not in ORIGINALS and resource.kind not in EDITED:
        return Problem(item, f"unknown kind of file {resource.kind}")
    size = resource.size
    if not size:
        return Problem(item, "unknown or zero size")
    name = resource.name
    if not name or name.startswith(".") or "/" in name:
        return Problem(item, f"unusable name {name!r}")
    if resource.kind in ORIGINALS:
        return Download(item, resource, mark_burst(item, name), size)
    edited = name_edited(item, ResourceKind(resource.kind), name)
    if isinstance(edited, Problem):
        return edited
    return Download(item, resource, edited, size)


def name_edited(item: Item, kind: ResourceKind, name: str) -> str | Problem:
    """Name the edited version after the original, keeping its own extension"""
    originals = [other.name for other in item.resources if other.kind == EDITED[kind]]
    if len(originals) != 1:
        return Problem(item, f"no single original of the edited version {name!r}")
    extension = Path(name).suffix
    if not extension:
        return Problem(item, f"no extension of the edited version {name!r}")
    return f"{Path(mark_burst(item, originals[0])).stem} (edited){extension}"


def mark_burst(item: Item, name: str) -> str:
    """Show in the name of a file that it's a shot of a burst"""
    if item.burst is None:
        return name
    path = Path(name)
    return f"{path.stem} (burst){path.suffix}"


def choose_name(name: str, taken: Iterable[str]) -> str:
    """Keep the name if it's free, otherwise add the lowest free number to it"""
    names = tuple(taken)
    path = Path(name)
    if is_free(path, names):
        return name
    return number_path(path, names).name


def find_trashable(done: Iterable[Item], current: Iterable[Item]) -> tuple[Item, ...]:
    """Choose downloaded items which are still the same in Apple Photos"""
    now = {item.id: item for item in current}
    return tuple(item for item in done if now.get(item.id) == item)


def keep_bursts_whole(
    ready: Sequence[Item], current: Iterable[Item]
) -> tuple[tuple[Item, ...], tuple[Item, ...]]:
    """Choose items safe to trash without trashing other shots of a burst

    A burst is safe only if all its shots which are in Apple Photos now are ready.
    Also returns the first ready shot of each burst which isn't.
    """
    ids = {item.id for item in ready}
    broken = {item.burst for item in current if item.id not in ids} - {None}
    trashable = tuple(item for item in ready if item.burst not in broken)
    kept = {item.burst: item for item in reversed(ready) if item.burst in broken}
    return trashable, tuple(reversed(kept.values()))


def temporary_name(token: str) -> str:
    """Name a file which is being downloaded, the token being 32 hex digits

    Not starting with a dot: iCloud Drive hides such a file, also after it's renamed.
    """
    return f"cindy-pull-{token}.part"


def is_temporary_name(name: str) -> bool:
    """Tell whether the file is an incomplete or unused download"""
    return TEMPORARY_NAME.fullmatch(name) is not None


def find_versions(name: str, taken: Iterable[str]) -> tuple[str, ...]:
    """Find taken names which are the name, or a numbered one as choose_name() makes"""
    path = Path(name)
    stem, suffix = (re.escape(name_key(part)) for part in (path.stem, path.suffix))
    numbered = re.compile(rf"{stem} \(\d+\){suffix}")
    return tuple(
        other
        for other in taken
        if name_key(other) == name_key(name) or numbered.fullmatch(name_key(other))
    )


def is_dated_as(size: int, modified: float, taken: datetime) -> bool:
    """Tell whether the file isn't empty and was modified when the item was taken

    A complete download has that date, as precisely as disks can keep it. It tells a
    rendering of an earlier run, as each export differs and the content can't be
    compared. With the size, it also tells an original which needn't be downloaded
    again, and so may be trashed in Apple Photos without comparing bytes.
    """
    return size > 0 and abs(modified - taken.timestamp()) < DATE_PRECISION


def describe(item: Item) -> str:
    """Tell the user which item it is, by the name of its photo or video"""
    names = (
        resource.name
        for resource in item.resources
        if resource.kind in {ResourceKind.PHOTO, ResourceKind.VIDEO}
    )
    return f"{next(names, item.id)} from {item.taken.astimezone():%Y-%m-%d %H:%M}"


def count_items(number: int) -> str:
    """Say how many items there are"""
    return f"{number} item" if number == 1 else f"{number} items"


def format_size(size: int) -> str:
    """Show the size as Finder does, in units of 1000"""
    if size < 10**9:
        return f"{size / 10**6:.1f} MB"
    return f"{size / 10**9:.1f} GB"


def log_name(started: datetime) -> str:
    """Name the log of a run which started then"""
    return f"cindy-pull {started:%Y-%m-%d at %H.%M.%S}.log"


def is_log_name(name: str) -> bool:
    """Tell whether the file is a log of a pull"""
    return LOG_NAME.fullmatch(name) is not None


def count_files(number: int) -> str:
    """Say how many files there are"""
    return f"{number} file" if number == 1 else f"{number} files"


def measure_progress(
    plans: Sequence[Sequence[Download]],
    done: Collection[int],
    skipped: Collection[int] = (),
) -> Progress:
    """Say how far the downloading is

    Done and skipped are numbers of files in the order of the plans, the skipped ones
    being done, too.
    """
    numbers = count()
    items = [[next(numbers) for _ in plan] for plan in plans]
    sizes = [download.size for plan in plans for download in plan]
    return Progress(
        len(done),
        len(sizes),
        sum(all(number in done for number in item) for item in items),
        len(plans),
        sum(sizes[number] for number in done),
        sum(sizes),
        sum(sizes[number] for number in skipped),
    )


def find_present(
    downloads: Sequence[Download], files: Mapping[str, tuple[int, float]]
) -> dict[int, str]:
    """Find which files to be downloaded are there already, without comparing bytes

    The files are those in the directory, with their sizes and dates of modification.
    One is a copy if it has the name, or a numbered one, the size and the date the item
    was taken. A rendering has no known size. Returns the names by numbers of the
    downloads. A file which more of them could be stands for none, as it isn't known
    whose it is.
    """
    by_size: dict[int, list[str]] = {}
    for name, (size, _) in files.items():
        by_size.setdefault(size, []).append(name)
    matches = [
        find_versions(
            download.name,
            (
                name
                for name in (
                    files if download.rendered else by_size.get(download.size, ())
                )
                if is_dated_as(*files[name], download.item.taken)
            ),
        )
        for download in downloads
    ]
    wanted = Counter(name for names in matches for name in names)
    present: dict[int, str] = {}
    for number, names in enumerate(matches):
        only = [name for name in names if wanted[name] == 1]
        if only:
            present[number] = only[0]
    return present


def format_progress(progress: Progress, elapsed: float) -> str:
    """Draw the progress bar, estimating the time left from the seconds so far

    The estimate comes first, so that a narrow terminal cuts off something else.
    """
    done = progress.bytes_done / progress.bytes if progress.bytes else 1
    filled = int(done * BAR_WIDTH)
    bar = f"[{'#' * filled}{'.' * (BAR_WIDTH - filled)}] {int(done * 100):3}%"
    downloaded = progress.bytes_done - progress.skipped_bytes
    if downloaded and progress.bytes_done < progress.bytes:
        left = elapsed * (progress.bytes - progress.bytes_done) / downloaded
        bar += f", {format_duration(left)} left"
    return (
        f"{bar}, {format_size(progress.bytes_done)} of {format_size(progress.bytes)}, "
        f"{progress.files_done}/{progress.files} files, "
        f"{progress.items_done}/{progress.items} items"
    )


def format_duration(seconds: float) -> str:
    """Say roughly how long it is, rounding up to minutes"""
    if seconds < SECONDS_IN_MINUTE:
        return "less than a minute"
    hours, minutes = divmod(ceil(seconds / SECONDS_IN_MINUTE), 60)
    return f"about {hours} h {minutes} min" if hours else f"about {minutes} min"
