import base64
import struct
import subprocess
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import pytest

from cindy import photos, trash

# The smallest JPEG exiftool can write tags to
JPEG = base64.b64decode(
    "/9j/4AAQSkZJRgABAQEASABIAAD/2wBDAP//////////////////////////////////////////////"
    "////////////////////////////////////////wgALCAABAAEBAREA/8QAFBABAAAAAAAAAAAAAAAA"
    "AAAAAP/aAAgBAQABPxA="
)

type MakePhoto = Callable[..., Path]
type MakeVideo = Callable[..., Path]


def write_tags(path: Path, tags: dict[str, str]) -> None:
    if tags:
        args = [f"-{tag}={value}" for tag, value in tags.items()]
        subprocess.run(  # noqa: S603
            ["exiftool", "-q", "-n", "-overwrite_original", *args, "--", str(path)],  # noqa: S607
            check=True,
        )


def set_lock(path: Path, flag: str) -> None:
    """Lock the file as Finder does with uchg, or unlock it with nouchg"""
    subprocess.run(["/usr/bin/chflags", flag, str(path)], check=True)  # noqa: S603


def atom(kind: bytes, content: bytes) -> bytes:
    return struct.pack(">I4s", 8 + len(content), kind) + content


@pytest.fixture(autouse=True)
def trashed(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> Path:
    """Replace the Trash for all tests, so that none can use the real one"""
    directory = tmp_path_factory.mktemp("trash")
    command = ("sh", "-c", 'mv "$1" "$0"', str(directory))
    monkeypatch.setattr(trash, "COMMAND", command)
    return directory


@pytest.fixture
def make_photo(tmp_path: Path) -> MakePhoto:
    def make(name: str, **tags: str) -> Path:
        path = tmp_path / name
        path.write_bytes(JPEG)
        write_tags(path, tags)
        return path

    return make


@pytest.fixture
def make_video(tmp_path: Path) -> MakeVideo:
    def make(name: str, created_at: datetime, **tags: str) -> Path:
        created = int((created_at - datetime(1904, 1, 1, tzinfo=UTC)).total_seconds())
        header = (
            struct.pack(">5I", 0, created, created, 1000, 1000)
            + struct.pack(">IH10x", 0x10000, 0x100)
            + struct.pack(">9I", 0x10000, 0, 0, 0, 0x10000, 0, 0, 0, 0x40000000)
            + bytes(24)
            + struct.pack(">I", 2)
        )
        path = tmp_path / name
        # Phones write moov at the end of the file, where exiftool -fast2 misses it
        path.write_bytes(
            atom(b"ftyp", b"qt  " + bytes(4) + b"qt  ")
            + atom(b"mdat", bytes(8))
            + atom(b"moov", atom(b"mvhd", header))
        )
        write_tags(path, tags)
        return path

    return make


@pytest.fixture(autouse=True)
def no_photos(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the real script unreachable, so that no test can touch the library"""
    command = ("sh", "-c", 'echo "tests must fake Apple Photos" >&2; exit 1')
    monkeypatch.setattr(photos, "COMMAND", command)
