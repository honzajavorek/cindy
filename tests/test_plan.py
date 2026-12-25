from datetime import timedelta, timezone
from pathlib import Path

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


def test_skips_files_that_should_stay() -> None:
    plan = plan_moves(
        {
            Path("notes.txt"): {"MIMEType": "text/plain"},
            Path("blob.bin"): {"Error": "Unknown file type"},
            Path("undated.jpg"): {"MIMEType": "image/jpeg"},
        }
    )

    assert plan == Plan(
        moves=(),
        skipped=(
            Problem(Path("notes.txt"), "not a photo or video"),
            Problem(Path("blob.bin"), "not a photo or video"),
            Problem(Path("undated.jpg"), "no date taken"),
        ),
        failures=(),
    )


def test_reports_every_failure() -> None:
    plan = plan_moves(
        {
            Path("empty.jpg"): {"Error": "File is empty"},
            Path("good.jpg"): PHOTO,
            Path("bad.jpg"): PHOTO | {"CreateDate": "2024:13:45 99:00:00"},
        }
    )

    assert plan.failures == (
        Problem(Path("empty.jpg"), "File is empty"),
        Problem(Path("bad.jpg"), "Could not parse date '2024:13:45 99:00:00'"),
    )
    assert [move.source for move in plan.moves] == [Path("good.jpg")]


def test_only_some_warnings_mean_damage() -> None:
    plan = plan_moves(
        {
            Path("cut.jpg"): {
                "MIMEType": "image/jpeg",
                "Warning": "JPEG format error",
            },
            Path("cut.mov"): {
                "MIMEType": "video/quicktime",
                "CreateDate": "2024:05:01 10:00:00",
                "Warning": "Truncated 'mdat' data at offset 0x1c",
            },
            Path("cut.mp4"): {
                "MIMEType": "video/mp4",
                "Warning": "Unknown trailer with truncated 'mdat' data at offset 0x5bb",
            },
            Path("dated.jpg"): PHOTO | {"Warning": "[minor] Unrecognized MakerNotes"},
            Path("healthy.jpg"): {
                "MIMEType": "image/jpeg",
                "Warning": "IPTCDigest is not current. XMP may be out of sync",
            },
        }
    )

    assert [move.source for move in plan.moves] == [Path("dated.jpg")]
    assert plan.skipped == (
        Problem(
            Path("healthy.jpg"),
            "no date taken (IPTCDigest is not current. XMP may be out of sync)",
        ),
    )
    assert [failure.path for failure in plan.failures] == [
        Path("cut.jpg"),
        Path("cut.mov"),
        Path("cut.mp4"),
    ]
    assert plan.failures[0].reason == "JPEG format error"
