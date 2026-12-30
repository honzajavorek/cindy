"""Decides what happens to each file, without touching any of them"""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, tzinfo
from pathlib import Path

from cindy.dates import find_date_taken, parse_datetime

SCREENSHOTS_DIR = "screenshots"
RECORDINGS_DIR = "recordings"
MEMES_DIR = "memes"
CHATS_DIR = "chats"
DOWNLOADS_DIR = "downloads"
AUDIO_DIR = "audio"
PDFS_DIR = "pdfs"
FILES_DIR = "files"
RANDOM_DIR = "random"
DAMAGED_DIR = "damaged"

# Other errors don't mean damage, e.g. exiftool may not have a permission to read
DAMAGE_ERROR = re.compile(
    r"File is empty|File format error|(Entire file|First .+ of file) is .+"
)

# Exiftool says text/plain for many kinds of files, so the extension tells more
EXTENSION_DIRS = {
    ".txt": "texts",
    ".md": "texts",
    ".rtf": "documents",
    ".doc": "documents",
    ".docx": "documents",
    ".odt": "documents",
    ".pages": "documents",
    ".xls": "documents",
    ".xlsx": "documents",
    ".ods": "documents",
    ".numbers": "documents",
    ".ppt": "documents",
    ".pptx": "documents",
    ".odp": "documents",
}

# Screenshots which lost the mark in metadata are recognized by how their apps name them
SCREENSHOT_NAMES = (
    # Browsers
    re.compile(r"Screenshot \d{4}-\d{2}-\d{2} at \d{2}-\d{2}-\d{2}\b"),
    # macOS, which doesn't pad the hour
    re.compile(r"Screenshot \d{4}-\d{2}-\d{2} at \d{1,2}\.\d{2}\.\d{2}\b"),
    # Mull on Android, which may number the files
    re.compile(r"Screenshot_\d{8}-\d{6}_Mull(?:_\d+)?\b"),
    # Townscaper
    re.compile(r"Townscaper \d{4}-\d{2}-\d{2} \d{2}-\d{2}-\d{2}\b"),
)

# Unlike in names of screenshots, macOS pads the hour here
SCREEN_RECORDING_NAME = re.compile(
    r"Screen Recording \d{4}-\d{2}-\d{2} at \d{2}\.\d{2}\.\d{2}\b"
)

# Videos downloaded by yt-dlp, named by the uploader or with an ID in brackets
DOWNLOADED_VIDEO_NAME = re.compile(r"Video by ")
DOWNLOADED_VIDEO_ID = re.compile(r"\[(?:[A-Za-z0-9_-]{11}|[0-9]+)\]$")

# As macOS notes them, when they save a file
CHAT_APPS = frozenset({"Signal", "Telegram"})

PHOTO_CREATORS = {
    "com.apple.mobilesafari": (DOWNLOADS_DIR, "Safari"),
    "ph.telegra.Telegraph": (CHATS_DIR, "Telegram"),
    "net.whatsapp.WhatsApp": (CHATS_DIR, "WhatsApp"),
    "org.whispersystems.signal": (CHATS_DIR, "Signal"),
    "com.facebook.Messenger": (CHATS_DIR, "Facebook Messenger"),
}
UUID4 = re.compile(
    r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}",
    re.IGNORECASE,
)

# Files saved from chat apps, named by when they were sent or saved
CHAT_NAMES = (
    # Telegram
    re.compile(r"photo_(\d{4}-\d{2}-\d{2}) (\d{2}\.\d{2}\.\d{2})(?: \(\d+\))?"),
    # Signal
    re.compile(r"signal-(\d{4}-\d{2}-\d{2})-(\d{6})(?: \(\d+\))?"),
    # WhatsApp
    re.compile(
        r"WhatsApp Image (\d{4}-\d{2}-\d{2}) at (\d{2}\.\d{2}\.\d{2})(?: \(\d+\))?"
    ),
)


@dataclass(frozen=True, slots=True)
class Move:
    """A file to be moved"""

    source: Path
    target: Path
    reason: str


@dataclass(frozen=True, slots=True)
class Problem:
    """A file that won't be moved, and why"""

    path: Path
    reason: str


@dataclass(frozen=True, slots=True)
class Plan:
    """What to do with the files

    Skipped files are left alone on purpose. Any failure means nothing should be moved.
    """

    moves: tuple[Move, ...]
    skipped: tuple[Problem, ...]
    failures: tuple[Problem, ...]


def plan_moves(
    files: Mapping[Path, Mapping[str, str]],
    *,
    apps: Mapping[Path, str] | None = None,
    creators: Mapping[Path, str] | None = None,
    created: Mapping[Path, datetime] | None = None,
    timezone: tzinfo | None = None,
) -> Plan:
    """Plan where to move files, based on their metadata

    Apps are names of the apps which saved the files, where known. Creators are IDs of
    the apps which saved them to Apple Photos, and matter only if apps don't decide.
    Created is when undated files were created, for those which nothing else places.
    Without it, they are skipped.
    """
    apps = apps or {}
    creators = creators or {}
    moves: list[Move] = []
    skipped: list[Problem] = []
    failures: list[Problem] = []

    for path, metadata in files.items():
        damage = find_damage_reason(metadata)
        if damage:
            moves.append(move_into(DAMAGED_DIR, path, damage))
            continue

        error = metadata.get("Error")
        if error == "Unknown file type":
            moves.append(move_other(path, mime_type=None))
            continue
        if error:
            failures.append(Problem(path, error))
            continue

        mime_type = metadata["MIMEType"]
        kind = mime_type.partition("/")[0]
        if kind not in {"image", "video"}:
            moves.append(move_other(path, mime_type))
            continue

        named = move_by_name(path, kind, metadata)
        if named:
            moves.append(named)
            continue

        try:
            taken = find_date_taken(
                metadata, is_video=kind == "video", timezone=timezone
            )
            move = (
                move_into(taken.day.isoformat(), path, taken.origin)
                if taken
                else move_undated(
                    path, metadata, apps.get(path), creators.get(path, "")
                )
                or (None if created is None else move_by_guess(path, metadata, created))
            )
        except ValueError as e:
            failures.append(Problem(path, str(e)))
            continue
        if move:
            moves.append(move)
        else:
            skipped.append(Problem(path, "no date taken"))

    return Plan(tuple(moves), tuple(skipped), tuple(failures))


def app_candidates(
    files: Mapping[Path, Mapping[str, str]],
) -> tuple[list[Path], list[Path]]:
    """List undated files, and images among them, whose saving app is worth checking"""
    undated = [skip.path for skip in plan_moves(files).skipped]
    images = [path for path in undated if files[path]["MIMEType"].startswith("image/")]
    return undated, images


def move_by_name(path: Path, kind: str, metadata: Mapping[str, str]) -> Move | None:
    """Move a screenshot or a screen recording, whether it has a date or not"""
    if kind == "image":
        reason = find_screenshot_reason(path.name, metadata)
        if reason:
            return move_into(SCREENSHOTS_DIR, path, reason)
    elif SCREEN_RECORDING_NAME.match(path.name):
        return move_into(RECORDINGS_DIR, path, "the file name")
    return None


def move_undated(
    path: Path,
    metadata: Mapping[str, str],
    app: str | None,
    creator: str,
) -> Move | None:
    """Classify undated media by name or saving app"""
    if metadata["MIMEType"].startswith("video/") and is_meme_name(path):
        return move_into(MEMES_DIR, path, "the file name")
    day = find_chat_day(path)
    if day:
        return move_into(f"{CHATS_DIR}/{day.isoformat()}", path, "the file name")

    if app in CHAT_APPS:
        return move_by_modified(CHATS_DIR, path, metadata, f"a file saved by {app}")
    if creator in PHOTO_CREATORS:
        directory, source = PHOTO_CREATORS[creator]
        return move_by_modified(directory, path, metadata, f"a file saved by {source}")
    return None


def move_by_guess(
    path: Path, metadata: Mapping[str, str], created: Mapping[Path, datetime]
) -> Move:
    """Move an undated file with no better evidence by its name or date created"""
    if metadata["MIMEType"] == "image/jpeg" and UUID4.fullmatch(path.stem):
        evidence = "a JPEG with a UUIDv4 file name"
        return move_by_modified(CHATS_DIR, path, metadata, evidence)
    date_created = created[path]
    return move_into(
        f"{RANDOM_DIR}/{date_created.date().isoformat()}",
        path,
        f"the date created {date_created:%Y-%m-%d %H:%M:%S}, there's no date taken",
    )


def move_by_modified(
    directory: str, path: Path, metadata: Mapping[str, str], evidence: str
) -> Move:
    """Move a file to a subdirectory by the day it was modified"""
    modified = metadata["FileModifyDate"]
    day = parse_datetime(modified).date()
    return move_into(
        f"{directory}/{day.isoformat()}",
        path,
        f"FileModifyDate {modified} of {evidence}",
    )


def find_chat_day(path: Path) -> date | None:
    """Read the day from the name a chat app gave the file, or return None"""
    for pattern in CHAT_NAMES:
        match = pattern.fullmatch(path.stem)
        if match:
            digits = "".join(filter(str.isdigit, "".join(match.groups())))
            try:
                # Only checks the date and takes the day, there's no time zone
                return datetime.strptime(digits, "%Y%m%d%H%M%S").date()  # noqa: DTZ007
            except ValueError as e:
                raise ValueError("impossible date in the file name") from e
    return None


def move_other(path: Path, mime_type: str | None) -> Move:
    """Move a file which isn't a photo or video to a directory by its kind

    None means that exiftool doesn't know the type.
    """
    reason = f"MIMEType {mime_type}" if mime_type else "unknown file type"
    if mime_type and mime_type.startswith("audio/"):
        return move_into(AUDIO_DIR, path, reason)
    if mime_type == "application/pdf":
        return move_into(PDFS_DIR, path, reason)
    extension = path.suffix.lower()
    if extension in EXTENSION_DIRS:
        return move_into(EXTENSION_DIRS[extension], path, f"the {extension} extension")
    return move_into(FILES_DIR, path, reason)


def move_into(directory: str, path: Path, reason: str) -> Move:
    """Move the file to a directory next to it, keeping its name"""
    return Move(path, path.parent / directory / path.name, reason)


def find_damage_reason(metadata: Mapping[str, str]) -> str | None:
    """Explain why the file is damaged, or return None if it isn't"""
    error = metadata.get("Error")
    if error:
        return f'the error "{error}"' if DAMAGE_ERROR.fullmatch(error) else None
    # Only damage is reported as a warning, see exiftool.py
    warning = metadata.get("Warning")
    return f'the warning "{warning}"' if warning else None


def is_meme_name(path: Path) -> bool:
    """Tell whether the name is of a video downloaded by yt-dlp"""
    return bool(
        DOWNLOADED_VIDEO_NAME.match(path.name) or DOWNLOADED_VIDEO_ID.search(path.stem)
    )


def find_screenshot_reason(name: str, metadata: Mapping[str, str]) -> str | None:
    """Explain why the image is a screenshot, or return None if it isn't"""
    # Written by macOS and iPhone
    if metadata.get("UserComment") == "Screenshot":
        return "UserComment Screenshot"
    if any(pattern.match(name) for pattern in SCREENSHOT_NAMES):
        return "the file name"
    return None
