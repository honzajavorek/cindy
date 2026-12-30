"""Reads and sets dates of files"""

import ctypes
import os
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from pathlib import Path

# struct attrlist and the flags of setattrlist(2)
ATTR_BIT_MAP_COUNT = 5
ATTR_CMN_CRTIME = 0x200
ATTR_CMN_MODTIME = 0x400


class AttributeList(ctypes.Structure):
    """Which attributes setattrlist is about to set"""

    _fields_ = (
        ("bitmapcount", ctypes.c_ushort),
        ("reserved", ctypes.c_uint16),
        ("commonattr", ctypes.c_uint32),
        ("volattr", ctypes.c_uint32),
        ("dirattr", ctypes.c_uint32),
        ("fileattr", ctypes.c_uint32),
        ("forkattr", ctypes.c_uint32),
    )


class Timespec(ctypes.Structure):
    """A time as the system takes it"""

    _fields_ = (("seconds", ctypes.c_long), ("nanoseconds", ctypes.c_long))


def read_created(paths: Iterable[Path]) -> dict[Path, datetime]:
    """Read when the files were created, in the time zone of the computer"""
    return {
        path: datetime.fromtimestamp(path.lstat().st_birthtime).astimezone()
        for path in paths
    }


def set_dates(path: Path, date: datetime) -> None:
    """Set the dates the file was created and modified

    os.utime() isn't enough, on exFAT it leaves the date of creation as it was.
    """
    since_epoch = date - datetime(1970, 1, 1, tzinfo=UTC)
    seconds, microseconds = divmod(since_epoch // timedelta(microseconds=1), 10**6)
    time = Timespec(seconds, microseconds * 1000)
    attributes = AttributeList(
        ATTR_BIT_MAP_COUNT, 0, ATTR_CMN_CRTIME | ATTR_CMN_MODTIME, 0, 0, 0, 0
    )
    # In the order of the flags
    values = (Timespec * 2)(time, time)
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.setattrlist(
        os.fsencode(path),
        ctypes.byref(attributes),
        ctypes.byref(values),
        ctypes.c_size_t(ctypes.sizeof(values)),
        ctypes.c_ulong(0),
    ):
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), str(path))
