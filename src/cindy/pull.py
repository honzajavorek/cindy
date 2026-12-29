"""Decides what to pull from Apple Photos, without touching anything"""

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from enum import IntEnum
from pathlib import Path

from cindy.merge import companion_path, name_key, number_path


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
    """A photo or a video in Apple Photos"""

    id: str
    taken: datetime
    changed: datetime
    resources: tuple[Resource, ...]


@dataclass(frozen=True, slots=True)
class Download:
    """A file to be downloaded, and the name to save it under"""

    item: Item
    resource: Resource
    name: str


@dataclass(frozen=True, slots=True)
class Problem:
    """An item which won't be pulled, and why"""

    item: Item
    reason: str


def choose_items(
    items: Iterable[Item], now: datetime, days: int
) -> tuple[tuple[Item, ...], int]:
    """Choose items taken in the last days, oldest first, and count the older ones"""
    since = now - timedelta(days=days)
    every = sorted(items, key=lambda item: item.taken)
    chosen = tuple(item for item in every if item.taken >= since)
    return chosen, len(every) - len(chosen)


def plan_downloads(item: Item) -> tuple[Download, ...] | Problem:
    """Plan which files of the item to download, or explain why it can't be done

    A problem with any file is a problem of the whole item, so that it isn't trashed.
    """
    kinds = {resource.kind for resource in item.resources}
    if not kinds & {ResourceKind.PHOTO, ResourceKind.VIDEO}:
        return Problem(item, "no photo or video")
    downloads: list[Download] = []
    for resource in item.resources:
        if resource.kind in LEFT_OUT:
            continue
        name = name_file(item, resource)
        if isinstance(name, Problem):
            return name
        downloads.append(Download(item, resource, name))
    return tuple(downloads)


def name_file(item: Item, resource: Resource) -> str | Problem:
    """Get the name to save the file under, or explain why it can't be saved"""
    if resource.kind not in ORIGINALS and resource.kind not in EDITED:
        return Problem(item, f"unknown kind of file {resource.kind}")
    if not resource.size:
        return Problem(item, "unknown or zero size")
    name = resource.name
    if not name or name.startswith(".") or "/" in name:
        return Problem(item, f"unusable name {name!r}")
    if resource.kind in ORIGINALS:
        return name
    return name_edited(item, ResourceKind(resource.kind), name)


def name_edited(item: Item, kind: ResourceKind, name: str) -> str | Problem:
    """Name the edited version after the original, keeping its own extension"""
    originals = [other.name for other in item.resources if other.kind == EDITED[kind]]
    if len(originals) != 1:
        return Problem(item, f"no single original of the edited version {name!r}")
    extension = Path(name).suffix
    if not extension:
        return Problem(item, f"no extension of the edited version {name!r}")
    return f"{Path(originals[0]).stem} (edited){extension}"


def choose_name(name: str, taken: Iterable[str]) -> str:
    """Keep the name if it's free, otherwise add the lowest free number to it"""
    names = tuple(taken)
    path = Path(name)
    keys = {name_key(each) for each in names}
    if keys.isdisjoint({name_key(name), name_key(companion_path(path).name)}):
        return name
    return number_path(path, names).name


def find_trashable(done: Iterable[Item], current: Iterable[Item]) -> tuple[Item, ...]:
    """Choose downloaded items which are still the same in Apple Photos"""
    now = {item.id: item for item in current}
    return tuple(
        item
        for item in done
        if item.id in now
        and now[item.id].changed == item.changed
        and now[item.id].resources == item.resources
    )
