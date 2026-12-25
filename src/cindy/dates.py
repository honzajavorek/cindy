"""Finds out when a photo or a video was taken"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, tzinfo

PHOTO_TAGS = ("CreateDate", "DateTimeOriginal")

VIDEO_TAGS = ("CreationDate", "CreateDate", "DateTimeOriginal")

# The most common one goes first
DATETIME_FORMATS = (
    "%Y:%m:%d %H:%M:%S",
    "%Y:%m:%d %H:%M:%S%z",
    "%Y:%m:%d %H:%M:%S.%f",
    "%Y:%m:%d %H:%M:%S.%f%z",
    "%Y:%m:%d",
)


@dataclass(frozen=True, slots=True)
class DateTaken:
    """The day a file was taken, and an explanation of where it comes from"""

    day: date
    origin: str


def find_date_taken(
    metadata: Mapping[str, str], *, is_video: bool, timezone: tzinfo | None = None
) -> DateTaken | None:
    """Pick the date from the file's tags, or return None if there isn't any

    Videos store CreateDate in UTC, so it's converted to the given time zone.
    None means the time zone of the computer.
    """
    for tag in VIDEO_TAGS if is_video else PHOTO_TAGS:
        value = metadata.get(tag, "")
        # Cameras without a set clock write zeros
        if not value or value.startswith("0000"):
            continue
        taken_at = parse_datetime(value)
        if is_video and tag == "CreateDate" and taken_at.tzinfo is None:
            local = taken_at.replace(tzinfo=UTC).astimezone(timezone)
            return DateTaken(local.date(), f"{tag} {value} converted from UTC")
        return DateTaken(taken_at.date(), f"{tag} {value}")
    return None


def parse_datetime(value: str) -> datetime:
    """Parse a date as printed by exiftool"""
    for datetime_format in DATETIME_FORMATS:
        try:
            # Dates in photos have no time zone, they're local to where it was taken
            return datetime.strptime(value, datetime_format)  # noqa: DTZ007
        except ValueError:
            continue
    raise ValueError(f"Could not parse date {value!r}")
