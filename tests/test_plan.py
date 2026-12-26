from datetime import timedelta, timezone
from pathlib import Path

import pytest

from cindy.plan import Move, Plan, Problem, plan_moves

PHOTO = {"MIMEType": "image/jpeg", "CreateDate": "2024:05:01 10:00:00"}


def test_photo_moves_to_directory_named_by_date() -> None:
    path = Path("photos/x.jpg")

    assert plan_moves({path: PHOTO}) == Plan(
        moves=(
            Move(
                path,
                Path("photos/2024-05-01/x.jpg"),
                "CreateDate 2024:05:01 10:00:00",
            ),
        ),
        skipped=(),
        failures=(),
    )


def test_video_date_is_converted_to_time_zone() -> None:
    metadata = {"MIMEType": "video/quicktime", "CreateDate": "2024:05:01 22:30:00"}

    plan = plan_moves({Path("v.mov"): metadata}, timezone=timezone(timedelta(hours=2)))

    assert [move.target for move in plan.moves] == [Path("2024-05-02/v.mov")]


@pytest.mark.parametrize(
    ("name", "metadata", "reason"),
    [
        ("renamed.png", {"UserComment": "Screenshot"}, "UserComment Screenshot"),
        (
            "phone.png",
            {"UserComment": "Screenshot", "DateTimeOriginal": "2024:05:01 10:00:00"},
            "UserComment Screenshot",
        ),
        ("Screenshot 2026-11-30 at 10-02-59 Discord.png", {}, "the file name"),
        ("Screenshot 2026-11-30 at 10-02-59.png", {}, "the file name"),
    ],
)
def test_screenshot_moves_to_its_own_directory(
    name: str, metadata: dict[str, str], reason: str
) -> None:
    path = Path("photos") / name

    plan = plan_moves({path: {"MIMEType": "image/png"} | metadata})

    assert plan == Plan(
        moves=(Move(path, Path("photos/screenshots") / name, reason),),
        skipped=(),
        failures=(),
    )


@pytest.mark.parametrize(
    ("name", "metadata"),
    [
        ("a.jpg", {"UserComment": "Screenshot of my cat"}),
        ("Screenshot of my cat.jpg", {}),
        ("My Screenshot 2026-11-30 at 10-02-59.jpg", {}),
        (
            "Screenshot 2026-11-30 at 10-02-59.mov",
            {"MIMEType": "video/quicktime", "UserComment": "Screenshot"},
        ),
    ],
)
def test_similar_files_are_not_screenshots(name: str, metadata: dict[str, str]) -> None:
    plan = plan_moves({Path(name): PHOTO | metadata})

    assert [move.target for move in plan.moves] == [Path("2024-05-01") / name]


def test_damaged_screenshot_is_a_failure() -> None:
    metadata = {
        "MIMEType": "image/png",
        "UserComment": "Screenshot",
        "Warning": "Truncated PNG image",
    }

    plan = plan_moves({Path("a.png"): metadata})

    assert plan == Plan(
        moves=(), skipped=(), failures=(Problem(Path("a.png"), "Truncated PNG image"),)
    )


@pytest.mark.parametrize(
    ("name", "metadata", "directory", "reason"),
    [
        ("a.mp3", {"MIMEType": "audio/mpeg"}, "audio", "MIMEType audio/mpeg"),
        (
            "dated.m4a",
            {"MIMEType": "audio/mp4", "CreateDate": "2024:05:01 10:00:00"},
            "audio",
            "MIMEType audio/mp4",
        ),
        (
            "notes.txt",
            {"MIMEType": "text/plain", "Warning": "Truncated file"},
            "texts",
            "the .txt extension",
        ),
        ("README.MD", {"MIMEType": "text/plain"}, "texts", "the .md extension"),
        ("a.rtf", {"MIMEType": "text/rtf"}, "documents", "the .rtf extension"),
        (
            "a.doc",
            {"MIMEType": "application/msword"},
            "documents",
            "the .doc extension",
        ),
        ("a.docx", {"Error": "Unknown file type"}, "documents", "the .docx extension"),
        (
            "a.xls",
            {"MIMEType": "application/vnd.ms-excel"},
            "documents",
            "the .xls extension",
        ),
        ("subtitles.vtt", {"MIMEType": "text/plain"}, "files", "MIMEType text/plain"),
        ("a.csv", {"MIMEType": "text/csv"}, "files", "MIMEType text/csv"),
        ("song.txt", {"MIMEType": "audio/mpeg"}, "audio", "MIMEType audio/mpeg"),
        (
            "without extension",
            {"MIMEType": "application/pdf"},
            "pdfs",
            "MIMEType application/pdf",
        ),
        (
            "Screenshot 2026-11-30 at 10-02-59.pdf",
            {"MIMEType": "application/pdf"},
            "pdfs",
            "MIMEType application/pdf",
        ),
        ("a.dmg", {"Error": "Unknown file type"}, "files", "unknown file type"),
    ],
)
def test_other_files_move_to_directory_named_by_kind(
    name: str, metadata: dict[str, str], directory: str, reason: str
) -> None:
    path = Path("photos") / name

    assert plan_moves({path: metadata}) == Plan(
        moves=(Move(path, Path("photos") / directory / name, reason),),
        skipped=(),
        failures=(),
    )


def test_skips_photos_without_date() -> None:
    plan = plan_moves({Path("undated.jpg"): {"MIMEType": "image/jpeg"}})

    assert plan == Plan(
        moves=(), skipped=(Problem(Path("undated.jpg"), "no date taken"),), failures=()
    )


def test_reports_every_failure() -> None:
    plan = plan_moves(
        {
            Path("empty.jpg"): {"Error": "File is empty"},
            Path("cut.jpg"): PHOTO | {"Warning": "JPEG format error"},
            Path("good.jpg"): PHOTO,
            Path("bad.jpg"): PHOTO | {"CreateDate": "2024:13:45 99:00:00"},
        }
    )

    assert plan.failures == (
        Problem(Path("empty.jpg"), "File is empty"),
        Problem(Path("cut.jpg"), "JPEG format error"),
        Problem(Path("bad.jpg"), "Could not parse date '2024:13:45 99:00:00'"),
    )
    assert [move.source for move in plan.moves] == [Path("good.jpg")]
