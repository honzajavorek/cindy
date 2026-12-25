import json
import struct
import zlib
from pathlib import Path

import pytest
from conftest import JPEG, MakePhoto

from cindy import exiftool
from cindy.exiftool import get_batch_size, parse_output, read_metadata, run_exiftool


def test_parse_output() -> None:
    output = json.dumps(
        [
            {"SourceFile": "a.jpg", "MIMEType": "image/jpeg"},
            {"SourceFile": "b.jpg", "Error": "File is empty"},
        ]
    )

    assert parse_output(output, [Path("a.jpg"), Path("b.jpg")]) == {
        Path("a.jpg"): {"MIMEType": "image/jpeg"},
        Path("b.jpg"): {"Error": "File is empty"},
    }


@pytest.mark.parametrize("returned", [[], ["a.jpg"], ["a.jpg", "b.jpg", "c.jpg"]])
def test_parse_output_rejects_different_files(returned: list[str]) -> None:
    output = json.dumps([{"SourceFile": name} for name in returned])

    with pytest.raises(ValueError, match="different files"):
        parse_output(output, [Path("a.jpg"), Path("b.jpg")])


def test_parse_output_rejects_values_that_are_not_text() -> None:
    output = json.dumps([{"SourceFile": "a.jpg", "CreateDate": ["2024"]}])

    with pytest.raises(TypeError, match=r"CreateDate in a\.jpg"):
        parse_output(output, [Path("a.jpg")])


def test_parse_output_keeps_numbers_as_text() -> None:
    output = '[{"SourceFile": "a.mp3", "DateTimeOriginal": 2005, "CreateDate": 1.50}]'

    assert parse_output(output, [Path("a.mp3")]) == {
        Path("a.mp3"): {"DateTimeOriginal": "2005", "CreateDate": "1.50"}
    }


@pytest.mark.parametrize(
    ("files_count", "expected"),
    [(0, 20), (200, 20), (1000, 100), (1001, 101), (100_000, 500)],
)
def test_get_batch_size(files_count: int, expected: int) -> None:
    assert get_batch_size(files_count, workers=10) == expected


def test_read_metadata_covers_all_batches(
    make_photo: MakePhoto, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(exiftool, "MAX_BATCH_SIZE", 2)
    paths = [
        make_photo(f"{day}.jpg", CreateDate=f"2024:05:0{day} 10:00:00")
        for day in range(1, 4)
    ]

    metadata = read_metadata(paths)

    assert {path.name: tags["CreateDate"] for path, tags in metadata.items()} == {
        "1.jpg": "2024:05:01 10:00:00",
        "2.jpg": "2024:05:02 10:00:00",
        "3.jpg": "2024:05:03 10:00:00",
    }


def test_run_exiftool_raises_if_there_is_no_output(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="File not found"):
        run_exiftool([tmp_path / "missing.jpg"])


def png_chunk(kind: bytes, content: bytes) -> bytes:
    checksum = zlib.crc32(kind + content)
    return struct.pack(">I4s", len(content), kind) + content + checksum.to_bytes(4)


def test_only_damage_is_reported_as_warning(tmp_path: Path) -> None:
    # Text after the image data causes a harmless warning
    png = (
        b"\x89PNG\r\n\x1a\n"
        + png_chunk(b"IHDR", struct.pack(">IIBBBBB", 1, 1, 8, 0, 0, 0, 0))
        + png_chunk(b"IDAT", zlib.compress(bytes(2)))
        + png_chunk(b"tEXt", b"Comment\0hello")
    )
    contents = {
        "healthy.png": png + png_chunk(b"IEND", b""),
        "cut.png": png + png_chunk(b"IEND", b"")[:6],
        "cut.jpg": JPEG[:40],
    }
    for name, content in contents.items():
        (tmp_path / name).write_bytes(content)

    metadata = read_metadata([tmp_path / name for name in contents])

    assert {path.name: tags.get("Warning") for path, tags in metadata.items()} == {
        "healthy.png": None,
        "cut.png": "Truncated PNG image",
        "cut.jpg": "JPEG format error",
    }
