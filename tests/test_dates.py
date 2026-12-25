from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from cindy.dates import DateTaken, find_date_taken, parse_datetime

PRAGUE = ZoneInfo("Europe/Prague")
CEST = timezone(timedelta(hours=2))


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2024:05:01", datetime(2024, 5, 1)),  # noqa: DTZ001
        ("2024:05:01 10:20", datetime(2024, 5, 1, 10, 20)),  # noqa: DTZ001
        ("2024:05:01 10:20+02:00", datetime(2024, 5, 1, 10, 20, tzinfo=CEST)),
        ("2024:05:01 10:20:30", datetime(2024, 5, 1, 10, 20, 30)),  # noqa: DTZ001
        ("2024:05:01 10:20:30.5", datetime(2024, 5, 1, 10, 20, 30, 500000)),  # noqa: DTZ001
        ("2024:05:01 10:20:30+02:00", datetime(2024, 5, 1, 10, 20, 30, tzinfo=CEST)),
        (
            "2024:05:01 10:20:30.5+02:00",
            datetime(2024, 5, 1, 10, 20, 30, 500000, tzinfo=CEST),
        ),
    ],
)
def test_parse_datetime(value: str, expected: datetime) -> None:
    parsed = parse_datetime(value)

    assert parsed == expected
    assert parsed.utcoffset() == expected.utcoffset()


@pytest.mark.parametrize("value", ["2024:13:45 99:00:00", "2024-05-01", "2024"])
def test_parse_datetime_rejects_unknown_format(value: str) -> None:
    with pytest.raises(ValueError, match=value):
        parse_datetime(value)


def test_photo_prefers_date_taken_to_date_digitized() -> None:
    metadata = {
        "DateTimeOriginal": "2024:05:01 10:00:00",
        "CreateDate": "2024:05:09 10:00:00",
    }

    assert find_date_taken(metadata, is_video=False) == DateTaken(
        date(2024, 5, 1), "DateTimeOriginal 2024:05:01 10:00:00"
    )


@pytest.mark.parametrize(
    "empty", ["", "0000:00:00 00:00:00", "0000:00:00", "    :  :     :  :  "]
)
def test_empty_date_falls_back_to_next_tag(empty: str) -> None:
    metadata = {"DateTimeOriginal": empty, "CreateDate": "2024:05:01 10:00:00"}

    taken = find_date_taken(metadata, is_video=False)

    assert taken is not None
    assert taken.day == date(2024, 5, 1)


@pytest.mark.parametrize("is_video", [True, False])
def test_modification_time_is_not_date_taken(is_video: bool) -> None:  # noqa: FBT001
    metadata = {
        "ModifyDate": "2024:05:01 10:00:00",
        "FileModifyDate": "2024:05:01 10:00:00+02:00",
    }

    assert find_date_taken(metadata, is_video=is_video) is None


def test_photo_date_is_not_converted() -> None:
    metadata = {"CreateDate": "2024:05:01 22:30:00"}

    taken = find_date_taken(metadata, is_video=False, timezone=PRAGUE)

    assert taken is not None
    assert taken.day == date(2024, 5, 1)


def test_video_prefers_date_with_time_zone_and_keeps_its_day() -> None:
    metadata = {
        "CreationDate": "2024:05:02 07:30:00+09:00",
        "CreateDate": "2024:05:01 22:30:00",
    }

    taken = find_date_taken(metadata, is_video=True, timezone=ZoneInfo("UTC"))

    assert taken == DateTaken(
        date(2024, 5, 2), "CreationDate 2024:05:02 07:30:00+09:00"
    )


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2024:05:01 21:59:59", date(2024, 5, 1)),
        ("2024:05:01 22:00:00", date(2024, 5, 2)),  # summer, UTC+2
        ("2024:01:01 22:59:59", date(2024, 1, 1)),
        ("2024:01:01 23:00:00", date(2024, 1, 2)),  # winter, UTC+1
    ],
)
def test_video_create_date_is_converted_from_utc(value: str, expected: date) -> None:
    taken = find_date_taken({"CreateDate": value}, is_video=True, timezone=PRAGUE)

    assert taken == DateTaken(expected, f"CreateDate {value} converted from UTC")


def test_video_date_marked_as_utc_is_converted() -> None:
    metadata = {"DateTimeOriginal": "2024:05:01 22:30:00Z"}

    taken = find_date_taken(metadata, is_video=True, timezone=PRAGUE)

    assert taken == DateTaken(
        date(2024, 5, 2), "DateTimeOriginal 2024:05:01 22:30:00Z converted from UTC"
    )


@pytest.mark.parametrize(
    ("tag", "value"),
    [
        ("CreateDate", "2024:05:01 23:30:00-05:00"),
        ("DateTimeOriginal", "2024:05:01 23:30:00"),
    ],
)
def test_local_video_date_is_not_converted(tag: str, value: str) -> None:
    taken = find_date_taken({tag: value}, is_video=True, timezone=PRAGUE)

    assert taken == DateTaken(date(2024, 5, 1), f"{tag} {value}")
