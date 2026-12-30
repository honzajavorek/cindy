from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from cindy.plan import Move, Plan, Problem, app_candidates, plan_moves

PHOTO = {"MIMEType": "image/jpeg", "CreateDate": "2024:05:01 10:00:00"}
CREATED = datetime(2025, 9, 20, 0, 30, tzinfo=timezone(timedelta(hours=2)))


def random(path: Path) -> Plan:
    """Plan for an undated file with the date above and nothing else to go by"""
    reason = "the date created 2025-09-20 00:30:00, there's no date taken"
    target = path.parent / "random/2025-09-20" / path.name
    return Plan(moves=(Move(path, target, reason),), failures=())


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
        failures=(),
    )


def test_video_date_is_converted_to_time_zone() -> None:
    metadata = {"MIMEType": "video/quicktime", "CreateDate": "2024:05:01 22:30:00"}

    plan = plan_moves({Path("v.mov"): metadata}, timezone=timezone(timedelta(hours=2)))

    assert [move.target for move in plan.moves] == [Path("2024-05-02/v.mov")]


@pytest.mark.parametrize(
    ("name", "metadata", "day", "reason"),
    [
        (
            "renamed.png",
            {"UserComment": "Screenshot"},
            "2025-09-20",
            "UserComment Screenshot and the date created 2025-09-20 00:30:00",
        ),
        (
            "phone.png",
            {"UserComment": "Screenshot", "DateTimeOriginal": "2024:05:01 10:00:00"},
            "2024-05-01",
            "UserComment Screenshot and DateTimeOriginal 2024:05:01 10:00:00",
        ),
        # Metadata goes before the name
        (
            "Screenshot 2025-08-05 at 17.23.46.png",
            {"CreateDate": "2024:05:01 10:00:00"},
            "2024-05-01",
            "the file name and CreateDate 2024:05:01 10:00:00",
        ),
        (
            "Screenshot 2025-08-05 at 17.23.46.png",
            {"UserComment": "Screenshot"},
            "2025-08-05",
            "UserComment Screenshot and the file name",
        ),
        *(
            (name, {}, day, "the file name")
            for name, day in [
                ("Screenshot 2025-02-11 at 16-43-08 Example.png", "2025-02-11"),
                ("Screenshot 2025-02-11 at 16-43-08.png", "2025-02-11"),
                ("Screenshot 2025-08-05 at 17.23.46.png", "2025-08-05"),
                ("Screenshot_20250924-113407_Mull.jpg", "2025-09-24"),
                ("Townscaper 2025-04-19 07-15-33.png", "2025-04-19"),
                ("Screenshot_20250924-113407_Mull_1.webp", "2025-09-24"),
                ("Screenshot 2025-01-17 at 8.12.35.png", "2025-01-17"),
                ("Screenshot 2025-01-17 at 0.37.52.png", "2025-01-17"),
            ]
        ),
    ],
)
def test_screenshot_moves_to_its_own_directory_by_date(
    name: str, metadata: dict[str, str], day: str, reason: str
) -> None:
    path = Path("photos") / name

    plan = plan_moves(
        {path: {"MIMEType": "image/png"} | metadata}, created={path: CREATED}
    )

    assert plan == Plan(
        moves=(Move(path, Path("photos/screenshots") / day / name, reason),),
        failures=(),
    )


@pytest.mark.parametrize(
    ("name", "metadata", "problem"),
    [
        ("Screenshot 2025-02-31 at 16-43-08.png", {}, "impossible date in the file"),
        (
            "a.png",
            {"UserComment": "Screenshot", "CreateDate": "yesterday"},
            "Could not parse date 'yesterday'",
        ),
    ],
)
def test_screenshot_with_bad_date_is_a_problem(
    name: str, metadata: dict[str, str], problem: str
) -> None:
    path = Path(name)
    files = {path: {"MIMEType": "image/png"} | metadata}

    plan = plan_moves(files, created={path: CREATED})

    assert not plan.moves
    assert [failure.path for failure in plan.failures] == [path]
    assert problem in plan.failures[0].reason
    assert app_candidates(files, {path: CREATED}) == ([], [])


@pytest.mark.parametrize(
    ("name", "metadata"),
    [
        ("a.jpg", {"UserComment": "Screenshot of my cat"}),
        ("Screenshot of my cat.jpg", {}),
        ("My Screenshot 2025-02-11 at 16-43-08.jpg", {}),
        ("Screenshot 2025-08-05 at 17.23.jpg", {}),
        ("Screenshot_20250924-113407.jpg", {}),
        ("Screenshot_20250924-113407_Mull_copy.jpg", {}),
        ("Townscaper 2025-04-19 07-15-33.mov", {"MIMEType": "video/quicktime"}),
        (
            "Screenshot 2025-02-11 at 16-43-08.mov",
            {"MIMEType": "video/quicktime", "UserComment": "Screenshot"},
        ),
        (
            "Screenshot 2025-08-05 at 17.23.46.mov",
            {"MIMEType": "video/quicktime"},
        ),
    ],
)
def test_similar_files_are_not_screenshots(name: str, metadata: dict[str, str]) -> None:
    plan = plan_moves({Path(name): PHOTO | metadata})

    assert [move.target for move in plan.moves] == [Path("2024-05-01") / name]


@pytest.mark.parametrize(
    "metadata",
    [
        {"MIMEType": "video/quicktime"},
        {"MIMEType": "video/quicktime", "CreationDate": "2024:05:01 10:00:00"},
    ],
)
def test_screen_recording_moves_to_recordings(metadata: dict[str, str]) -> None:
    name = "Screen Recording 2025-05-08 at 11.06.17.mov"
    path = Path("photos") / name

    assert plan_moves({path: metadata}) == Plan(
        moves=(Move(path, Path("photos/recordings") / name, "the file name"),),
        failures=(),
    )


@pytest.mark.parametrize(
    ("name", "metadata", "target"),
    [
        (
            "Screen Recording of my cat.mov",
            {"MIMEType": "video/quicktime"},
            None,
        ),
        (
            "Screen Recording 2025-05-08 at 11.06.mov",
            {"MIMEType": "video/quicktime", "CreationDate": "2024:05:01 10:00:00"},
            "2024-05-01",
        ),
        (
            "Screen Recording 2025-05-08 at 11.06.17.jpg",
            {"MIMEType": "image/jpeg", "CreateDate": "2024:05:01 10:00:00"},
            "2024-05-01",
        ),
    ],
)
def test_similar_files_are_not_screen_recordings(
    name: str, metadata: dict[str, str], target: str | None
) -> None:
    path = Path(name)
    plan = plan_moves({path: metadata}, created={path: CREATED})

    if target is None:
        assert plan == random(path)
    else:
        assert [move.target for move in plan.moves] == [Path(target) / name]


@pytest.mark.parametrize(
    "name",
    [
        "Video by someone.mp4",
        "Video by someone.1.mp4",
        "Clip [aB3dE6gH9jK].mp4",
        "Some title (remix) [a1_bC-d2_E3].mp4",
        "Nějaký vymyšlený titulek [1000000000000001].mp4",
    ],
)
def test_undated_meme_moves_to_memes(name: str) -> None:
    path = Path("photos") / name

    assert plan_moves({path: {"MIMEType": "video/mp4"}}) == Plan(
        moves=(Move(path, Path("photos/memes") / name, "the file name"),),
        failures=(),
    )


@pytest.mark.parametrize(
    "name",
    [
        "Video by someone.mp4",
        "Clip [aB3dE6gH9jK].mp4",
        "Clip [1000000000000001].mp4",
    ],
)
def test_dated_video_with_meme_name_moves_to_its_date(name: str) -> None:
    plan = plan_moves(
        {Path(name): {"MIMEType": "video/mp4", "CreateDate": "2024:05:01 10:00:00"}}
    )

    assert [move.target for move in plan.moves] == [Path("2024-05-01") / name]


@pytest.mark.parametrize(
    "name",
    [
        "Video 1.mp4",
        "My Video by someone.mp4",
        "Clip [aB3dE6gH9j].mp4",
        "Clip [aB3dE6gH9jK] copy.mp4",
        "Clip aB3dE6gH9jK.mp4",
    ],
)
def test_similar_undated_videos_are_not_memes(name: str) -> None:
    path = Path(name)

    plan = plan_moves({path: {"MIMEType": "video/mp4"}}, created={path: CREATED})

    assert plan == random(path)


def test_undated_image_with_meme_name_is_not_a_meme() -> None:
    path = Path("Clip [aB3dE6gH9jK].jpg")

    plan = plan_moves({path: {"MIMEType": "image/jpeg"}}, created={path: CREATED})

    assert plan == random(path)


@pytest.mark.parametrize(
    ("metadata", "reason"),
    [
        ({"Error": "File is empty"}, 'the error "File is empty"'),
        ({"Error": "File format error"}, 'the error "File format error"'),
        (
            {"Error": "Entire file is binary zeros"},
            'the error "Entire file is binary zeros"',
        ),
        (
            {"Error": "First 128 kB of file is binary zeros"},
            'the error "First 128 kB of file is binary zeros"',
        ),
        (PHOTO | {"Warning": "JPEG format error"}, 'the warning "JPEG format error"'),
        (
            {
                "MIMEType": "image/png",
                "UserComment": "Screenshot",
                "Warning": "Truncated PNG image",
            },
            'the warning "Truncated PNG image"',
        ),
        (
            {"MIMEType": "application/pdf", "Warning": "Truncated file"},
            'the warning "Truncated file"',
        ),
    ],
)
def test_damaged_file_moves_to_its_own_directory(
    metadata: dict[str, str], reason: str
) -> None:
    assert plan_moves({Path("photos/a"): metadata}) == Plan(
        moves=(Move(Path("photos/a"), Path("photos/damaged/a"), reason),),
        failures=(),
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
            {"MIMEType": "text/plain"},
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
            "Screenshot 2025-02-11 at 16-43-08.pdf",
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
        failures=(),
    )


@pytest.mark.parametrize("mime_type", ["image/jpeg", "image/png", "video/mp4"])
def test_undated_moves_to_random_by_date_created(mime_type: str) -> None:
    path = Path("photos/undated")
    metadata = {"MIMEType": mime_type, "FileModifyDate": "2025:10:01 10:00:00+02:00"}

    assert plan_moves({path: metadata}, created={path: CREATED}) == random(path)


def test_reports_every_failure() -> None:
    plan = plan_moves(
        {
            Path("locked.jpg"): {"Error": "Error opening file"},
            Path("new.raw"): {"Error": "Unsupported RAW file type"},
            Path("good.jpg"): PHOTO,
            Path("bad.jpg"): PHOTO | {"CreateDate": "2024:13:45 99:00:00"},
        }
    )

    assert plan.failures == (
        Problem(Path("locked.jpg"), "Error opening file"),
        Problem(Path("new.raw"), "Unsupported RAW file type"),
        Problem(Path("bad.jpg"), "Could not parse date '2024:13:45 99:00:00'"),
    )
    assert [move.source for move in plan.moves] == [Path("good.jpg")]


@pytest.mark.parametrize("mime_type", ["image/jpeg", "video/mp4"])
@pytest.mark.parametrize(
    ("name", "day"),
    [
        ("photo_2025-02-07 09.31.14.jpeg", "2025-02-07"),
        ("photo_2025-06-12 07.48.03 (1).jpeg", "2025-06-12"),
        ("signal-2025-09-18-071526.jpeg", "2025-09-18"),
        ("WhatsApp Image 2025-11-04 at 12.36.48.jpeg", "2025-11-04"),
    ],
)
def test_undated_chat_file_moves_to_chats(mime_type: str, name: str, day: str) -> None:
    path = Path("photos") / name

    assert plan_moves({path: {"MIMEType": mime_type}}) == Plan(
        moves=(Move(path, Path("photos/chats") / day / name, "the file name"),),
        failures=(),
    )


def test_dated_chat_file_moves_to_its_date() -> None:
    name = "signal-2025-09-18-071526.jpeg"

    plan = plan_moves({Path(name): PHOTO})

    assert [move.target for move in plan.moves] == [Path("2024-05-01") / name]


@pytest.mark.parametrize(
    "name",
    [
        "photo_2025-02-07.jpeg",
        "photo_2025-02-07 09.31.jpeg",
        "photo_2025-2-07 09.31.14.jpeg",
        "photo_2025-02-07 09.31.14 edited.jpeg",
        "my photo_2025-02-07 09.31.14.jpeg",
        "signal-2025-09-18-0715.jpeg",
        "signal-2025-09-18-071526-edited.jpeg",
        "WhatsApp Image 2025-11-04.jpeg",
        "WhatsApp Image 2025-11-04 at 12.36.jpeg",
    ],
)
def test_similar_undated_files_are_not_chats(name: str) -> None:
    path = Path(name)

    plan = plan_moves({path: {"MIMEType": "image/jpeg"}}, created={path: CREATED})

    assert plan == random(path)


@pytest.mark.parametrize(
    "name",
    [
        "photo_2025-02-30 09.31.14.jpeg",
        "signal-2025-13-31-071526.jpeg",
        "WhatsApp Image 2025-11-04 at 25.36.48.jpeg",
    ],
)
def test_chat_name_with_impossible_date_is_a_problem(name: str) -> None:
    path = Path(name)

    plan = plan_moves({path: {"MIMEType": "image/jpeg"}})

    assert plan == Plan(
        moves=(),
        failures=(Problem(path, "impossible date in the file name"),),
    )


@pytest.mark.parametrize("mime_type", ["image/jpeg", "video/mp4"])
@pytest.mark.parametrize("app", ["Signal", "Telegram"])
def test_undated_file_saved_by_chat_app_moves_to_chats(
    mime_type: str, app: str
) -> None:
    path = Path("photos/IMG_1234.jpg")
    modified = "2025:09:18 00:30:00+02:00"
    metadata = {"MIMEType": mime_type, "FileModifyDate": modified}

    assert plan_moves({path: metadata}, apps={path: app}) == Plan(
        moves=(
            Move(
                path,
                Path("photos/chats/2025-09-18/IMG_1234.jpg"),
                f"FileModifyDate {modified} of a file saved by {app}",
            ),
        ),
        failures=(),
    )


@pytest.mark.parametrize("app", ["Firefox", "sharingd", "signal", "Telegram Lite", ""])
def test_undated_file_saved_by_other_app_is_random(app: str) -> None:
    path = Path("IMG_1234.jpg")
    metadata = {
        "MIMEType": "image/jpeg",
        "FileModifyDate": "2025:09:18 10:00:00+02:00",
    }

    plan = plan_moves({path: metadata}, apps={path: app}, created={path: CREATED})

    assert plan == random(path)


@pytest.mark.parametrize(
    ("name", "metadata", "target"),
    [
        ("IMG_1.jpg", PHOTO, "2024-05-01/IMG_1.jpg"),
        (
            "signal-2025-02-07-071526.jpg",
            {"MIMEType": "image/jpeg"},
            "chats/2025-02-07/signal-2025-02-07-071526.jpg",
        ),
        ("Video by x.mp4", {"MIMEType": "video/mp4"}, "memes/Video by x.mp4"),
        (
            "IMG_1.png",
            {"MIMEType": "image/png", "UserComment": "Screenshot"},
            "screenshots/2025-09-20/IMG_1.png",
        ),
    ],
)
def test_app_is_the_last_resort(
    name: str, metadata: dict[str, str], target: str
) -> None:
    path = Path(name)
    metadata = metadata | {"FileModifyDate": "2025:09:18 10:00:00+02:00"}

    plan = plan_moves({path: metadata}, apps={path: "Signal"}, created={path: CREATED})

    assert [move.target for move in plan.moves] == [Path(target)]


def test_chat_file_with_bad_date_modified_is_a_problem() -> None:
    path = Path("IMG_1.jpg")
    metadata = {"MIMEType": "image/jpeg", "FileModifyDate": "yesterday"}

    plan = plan_moves({path: metadata}, apps={path: "Signal"})

    assert plan.failures == (Problem(path, "Could not parse date 'yesterday'"),)


@pytest.mark.parametrize(
    "name",
    [
        "abcdef01-2345-4678-9abc-0123456789ab.jpg",
        "ABCDEF01-2345-4678-9ABC-0123456789AB.JPG",
    ],
)
def test_uuid_jpeg_uses_modified_day_only_when_undated(name: str) -> None:
    path = Path(name)
    metadata = {"MIMEType": "image/jpeg", "FileModifyDate": "2025:09:18 00:30:00+02:00"}
    plan = plan_moves({path: metadata}, created={path: CREATED})
    assert [move.target for move in plan.moves] == [Path("chats/2025-09-18") / name]
    dated = plan_moves({path: PHOTO})
    assert [move.target for move in dated.moves] == [Path("2024-05-01") / name]


@pytest.mark.parametrize(
    ("name", "mime"),
    [
        ("abcdef01-2345-1678-9abc-0123456789ab.jpg", "image/jpeg"),
        ("abcdef01-2345-4678-1abc-0123456789ab.jpg", "image/jpeg"),
        ("abcdef01-2345-4678-9abc-0123456789ab-edited.jpg", "image/jpeg"),
        ("abcdef01-2345-4678-9abc-0123456789ab.png", "image/png"),
    ],
)
def test_other_uuid_like_files_are_random(name: str, mime: str) -> None:
    path = Path(name)
    assert plan_moves({path: {"MIMEType": mime}}, created={path: CREATED}) == random(
        path
    )


def test_quarantine_decides_before_creator() -> None:
    path = Path("abcdef01-2345-4678-9abc-0123456789ab.jpg")
    modified = "2025:09:18 00:30:00+02:00"
    plan = plan_moves(
        {path: {"MIMEType": "image/jpeg", "FileModifyDate": modified}},
        apps={path: "Signal"},
        creators={path: "com.apple.mobilesafari"},
    )
    assert plan.moves == (
        Move(
            path,
            Path("chats/2025-09-18") / path,
            f"FileModifyDate {modified} of a file saved by Signal",
        ),
    )


def test_app_candidates_include_uuid_before_guessing() -> None:
    photo = Path("abcdef01-2345-4678-9abc-0123456789ab.jpg")
    video = Path("clip.mov")
    files = {
        photo: {"MIMEType": "image/jpeg"},
        video: {"MIMEType": "video/quicktime"},
        Path("dated.jpg"): PHOTO,
    }
    screenshot = Path("shot.png")
    files[screenshot] = {"MIMEType": "image/png", "UserComment": "Screenshot"}
    created = dict.fromkeys(files, CREATED)
    assert app_candidates(files, created) == ([photo, video], [photo])


def test_uuid_with_invalid_modified_date_is_a_problem() -> None:
    photo = Path("abcdef01-2345-4678-9abc-0123456789ab.jpg")
    metadata = {"MIMEType": "image/jpeg", "FileModifyDate": "invalid"}
    plan = plan_moves({photo: metadata}, created={photo: CREATED})
    assert [failure.path for failure in plan.failures] == [photo]
