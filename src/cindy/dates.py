"""Finds out when a photo or a video was taken"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, tzinfo

# CreateDate is when the photo was digitized, which is much later for scans
PHOTO_TAGS = ("DateTimeOriginal", "CreateDate")

VIDEO_TAGS = ("CreationDate", "CreateDate", "DateTimeOriginal")

# The most common one goes first
DATETIME_FORMATS = (
    "%Y:%m:%d %H:%M:%S",
    "%Y:%m:%d %H:%M:%S%z",
    "%Y:%m:%d %H:%M:%S.%f",
    "%Y:%m:%d %H:%M:%S.%f%z",
    "%Y:%m:%d %H:%M",
    "%Y:%m:%d %H:%M%z",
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

    Videos often store dates in UTC, so those are converted to the given time zone.
    None means the time zone of the computer.
    """
    for tag in VIDEO_TAGS if is_video else PHOTO_TAGS:
        value = metadata.get(tag, "")
        if is_empty(value):
            continue
        taken_at = parse_datetime(value)
        # QuickTime has CreateDate in UTC without saying so, Matroska has Z in dates.
        # Dates with other offsets already are local to where the video was taken
        is_utc = value.endswith("Z") or (
            tag == "CreateDate" and taken_at.tzinfo is None
        )
        if is_video and is_utc:
            local = taken_at.replace(tzinfo=UTC).astimezone(timezone)
            return DateTaken(local.date(), f"{tag} {value} converted from UTC")
        return DateTaken(taken_at.date(), f"{tag} {value}")
    return None


def is_empty(value: str) -> bool:
    """Tell if it's what cameras write when they don't know the date

    That's either zeros, or a date with spaces instead of numbers.
    """
    return value.startswith("0000") or not value.strip(" :")


def parse_datetime(value: str) -> datetime:
    """Parse a date as printed by exiftool"""
    for datetime_format in DATETIME_FORMATS:
        try:
            # Dates in photos have no time zone, they're local to where it was taken
            return datetime.strptime(value, datetime_format)  # noqa: DTZ007
        except ValueError:
            continue
    raise ValueError(f"Could not parse date {value!r}")
