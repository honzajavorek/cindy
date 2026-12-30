"""Runs the whole program with real exiftool on temporary directories"""

import os
import signal
import struct
import subprocess
import time
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import pytest
from click import ClickException
from click.testing import CliRunner, Result
from conftest import JPEG, MakePhoto, MakeVideo, set_lock

from cindy import __main__, quarantine, touchid, trash
from cindy.__main__ import check_place, main
from cindy.filedates import set_dates
from cindy.places import ALLOWED_DIRS

CREATED = datetime(2025, 9, 20, 12).astimezone()
RANDOM = "the date created 2025-09-20 12:00:00, there's no date taken"


def run(*args: str) -> Result:
    return CliRunner().invoke(main, args)


def tree(directory: Path) -> set[str]:
    return {
        str(path.relative_to(directory))
        for path in directory.rglob("*")
        if path.is_file()
    }


@pytest.fixture(autouse=True)
def _allowed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Allow the test's directory, and make sure no test asks for a real finger"""
    monkeypatch.setattr(__main__, "ALLOWED_DIRS", (tmp_path,))
    monkeypatch.setattr(touchid, "COMMAND", ("sh", "-c", "echo Not expected"))


@pytest.fixture
def _refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(__main__, "ALLOWED_DIRS", ())


@pytest.fixture
def _prague(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    with monkeypatch.context() as patch:
        patch.setenv("TZ", "Europe/Prague")
        time.tzset()
        yield
    time.tzset()


def test_sorts_photos_by_date(tmp_path: Path, make_photo: MakePhoto) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo("b.jpg", CreateDate="2024:05:01 11:00:00")
    make_photo("dvě ž.jpg", DateTimeOriginal="2024:06:01 10:00:00")

    result = run(str(tmp_path))

    assert result.exit_code == 0
    assert tree(tmp_path) == {
        "2024-05-01/a.jpg",
        "2024-05-01/b.jpg",
        "2024-06-01/dvě ž.jpg",
    }
    assert "using CreateDate 2024:05:01 10:00:00" in result.output


def test_dry_run_changes_nothing(tmp_path: Path, make_photo: MakePhoto) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo("Screenshot 2025-02-11 at 16-43-08.jpg")
    set_dates(make_photo("undated.jpg"), CREATED)
    before = set(tmp_path.rglob("*"))

    result = run(str(tmp_path), "--dry-run")

    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == [
        f"Reading 3 files in {tmp_path.resolve()}",
        (
            "Would move Screenshot 2025-02-11 at 16-43-08.jpg to "
            "screenshots/2025-02-11/Screenshot 2025-02-11 at 16-43-08.jpg, "
            "using the file name"
        ),
        "Would move a.jpg to 2024-05-01/a.jpg, using CreateDate 2024:05:01 10:00:00",
        f"Would move undated.jpg to random/2025-09-20/undated.jpg, using {RANDOM}",
        "Dry run, nothing was moved",
    ]
    assert set(tmp_path.rglob("*")) == before


def test_dry_run_finds_problems(tmp_path: Path, make_photo: MakePhoto) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo("b.jpg", CreateDate="2024:05:02 10:00:00")
    (tmp_path / "2024-05-01").mkdir()
    (tmp_path / "2024-05-01" / "a.jpg").write_text("taken")

    result = run(str(tmp_path), "--dry-run")

    assert result.exit_code == 1
    assert "Problem with a.jpg: 2024-05-01/a.jpg already exists" in result.output
    assert "Would" not in result.output
    assert tree(tmp_path) == {"a.jpg", "b.jpg", "2024-05-01/a.jpg"}


def test_separates_screenshots(tmp_path: Path, make_photo: MakePhoto) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    set_dates(make_photo("marked.jpg", UserComment="Screenshot"), CREATED)
    make_photo("Screenshot 2025-02-11 at 16-43-08 Example.jpg")

    result = run(str(tmp_path))

    assert result.exit_code == 0
    assert tree(tmp_path) == {
        "2024-05-01/a.jpg",
        "screenshots/2025-09-20/marked.jpg",
        "screenshots/2025-02-11/Screenshot 2025-02-11 at 16-43-08 Example.jpg",
    }
    assert "using UserComment Screenshot" in result.output


def test_does_not_overwrite_screenshots(tmp_path: Path, make_photo: MakePhoto) -> None:
    set_dates(make_photo("a.jpg", UserComment="Screenshot"), CREATED)
    make_photo("b.jpg", CreateDate="2024:05:01 10:00:00")
    (tmp_path / "screenshots/2025-09-20").mkdir(parents=True)
    (tmp_path / "screenshots/2025-09-20/a.jpg").write_text("older")

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert "already exists" in result.output
    assert tree(tmp_path) == {"a.jpg", "b.jpg", "screenshots/2025-09-20/a.jpg"}
    assert (tmp_path / "screenshots/2025-09-20/a.jpg").read_text() == "older"


@pytest.mark.parametrize("args", [[], ["."]])
def test_sorts_current_directory(
    args: list[str],
    tmp_path: Path,
    make_photo: MakePhoto,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo("-b.jpg", CreateDate="2024:05:01 10:00:00")
    monkeypatch.chdir(tmp_path)

    result = run(*args)

    assert result.exit_code == 0
    assert tree(tmp_path) == {"2024-05-01/a.jpg", "2024-05-01/-b.jpg"}


@pytest.mark.parametrize("absolute", [True, False])
def test_prints_full_path_only_once(
    absolute: bool,  # noqa: FBT001
    tmp_path: Path,
    make_photo: MakePhoto,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    set_dates(make_photo("undated.jpg"), CREATED)
    monkeypatch.chdir(tmp_path)

    result = run(str(tmp_path) if absolute else ".")

    assert result.output.splitlines() == [
        f"Reading 2 files in {tmp_path.resolve()}",
        "Moving a.jpg to 2024-05-01/a.jpg, using CreateDate 2024:05:01 10:00:00",
        f"Moving undated.jpg to random/2025-09-20/undated.jpg, using {RANDOM}",
    ]


@pytest.mark.usefixtures("_prague")
def test_sorts_videos_by_local_date(tmp_path: Path, make_video: MakeVideo) -> None:
    night = datetime(2024, 5, 1, 22, 30, tzinfo=UTC)
    make_video("utc.mov", night)
    make_video("tokyo.mov", night, **{"Keys:CreationDate": "2024:05:03 07:30:00+09:00"})

    result = run(str(tmp_path))

    assert result.exit_code == 0
    assert tree(tmp_path) == {"2024-05-02/utc.mov", "2024-05-03/tokyo.mov"}
    assert "converted from UTC" in result.output


def test_repeated_run_adds_to_sorted_photos(
    tmp_path: Path, make_photo: MakePhoto
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    run(str(tmp_path))
    make_photo("b.jpg", CreateDate="2024:05:01 11:00:00")

    result = run(str(tmp_path))

    assert result.exit_code == 0
    assert tree(tmp_path) == {"2024-05-01/a.jpg", "2024-05-01/b.jpg"}


def test_separates_audio_and_other_files(tmp_path: Path, make_photo: MakePhoto) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    (tmp_path / "song.mp3").write_bytes(b"ID3\x03\x00\x00\x00\x00\x00\x00" + bytes(64))
    (tmp_path / "notes.txt").write_text("hello")
    (tmp_path / "letter.rtf").write_text("{\\rtf1 hello}")
    (tmp_path / "book.PDF").write_text("%PDF-1.4\n%%EOF\n")
    (tmp_path / "blob.bin").write_bytes(bytes([0, 1, 2, 3]) * 100)

    result = run(str(tmp_path))

    assert result.exit_code == 0
    assert tree(tmp_path) == {
        "2024-05-01/a.jpg",
        "audio/song.mp3",
        "texts/notes.txt",
        "documents/letter.rtf",
        "pdfs/book.PDF",
        "files/blob.bin",
    }


@pytest.mark.parametrize("name", ["files", "audio"])
def test_file_named_as_directory_for_others(
    name: str, tmp_path: Path, make_photo: MakePhoto
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    (tmp_path / "song.mp3").write_bytes(b"ID3\x03\x00\x00\x00\x00\x00\x00" + bytes(64))
    (tmp_path / name).write_text("hello")

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert f": {name} is not a directory\n" in result.output
    assert tree(tmp_path) == {"a.jpg", "song.mp3", name}


CHAT = "signal-2025-09-18-071526.jpg"

COMPANION = b"\x00\x05\x16\x07 metadata"


def test_sorts_chats_into_nested_directories(
    tmp_path: Path, make_photo: MakePhoto
) -> None:
    make_photo(CHAT)
    make_photo("photo_2025-02-07 09.31.14.jpg")

    result = run(str(tmp_path))

    assert result.exit_code == 0
    assert tree(tmp_path) == {
        f"chats/2025-09-18/{CHAT}",
        "chats/2025-02-07/photo_2025-02-07 09.31.14.jpg",
    }
    assert f"Moving {CHAT} to chats/2025-09-18/{CHAT}, using the file name" in (
        result.output
    )


def test_sorts_files_saved_by_chat_apps(
    tmp_path: Path, make_photo: MakePhoto, make_video: MakeVideo
) -> None:
    signal = make_photo("IMG_1234.jpg")
    telegram = make_video("IMG_1235.mov", datetime(1904, 1, 1, tzinfo=UTC))
    browser = make_photo("IMG_1236.jpg")
    modified = datetime(2025, 9, 18, 12).astimezone().timestamp()
    for path, app in (signal, "Signal"), (telegram, "Telegram"), (browser, "Firefox"):
        value = f"0081;68cb0f21;{app};"
        subprocess.run(  # noqa: S603
            ["xattr", "-w", "com.apple.quarantine", value, str(path)],  # noqa: S607
            check=True,
        )
        os.utime(path, (modified, modified))
    set_dates(browser, CREATED)

    result = run(str(tmp_path))

    assert result.exit_code == 0
    assert tree(tmp_path) == {
        "chats/2025-09-18/IMG_1234.jpg",
        "chats/2025-09-18/IMG_1235.mov",
        "random/2025-09-20/IMG_1236.jpg",
    }
    assert "of a file saved by Signal" in result.output


def test_moves_nothing_if_apps_cannot_be_read(
    tmp_path: Path, make_photo: MakePhoto, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo("undated.jpg")
    monkeypatch.setattr(quarantine, "COMMAND", ("sh", "-c", "echo Broken >&2"))

    result = run(str(tmp_path))

    assert isinstance(result.exception, RuntimeError)
    assert tree(tmp_path) == {"a.jpg", "undated.jpg"}


@pytest.mark.parametrize("blocker", ["chats", "chats/2025-09-18"])
def test_file_in_place_of_chats_directory(
    blocker: str, tmp_path: Path, make_photo: MakePhoto
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo(CHAT)
    path = tmp_path / blocker
    path.parent.mkdir(exist_ok=True)
    path.write_text("hello")
    before = tree(tmp_path)

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert f"Problem with {CHAT}: {blocker} is not a directory\n" in result.output
    assert tree(tmp_path) == before


@pytest.mark.parametrize("locked", ["chats", "chats/2025-09-18"])
def test_chats_directory_is_not_writable(
    locked: str, tmp_path: Path, make_photo: MakePhoto
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo(CHAT)
    path = tmp_path / locked
    path.mkdir(parents=True)
    path.chmod(0o555)

    try:
        result = run(str(tmp_path))
    finally:
        path.chmod(0o755)

    assert result.exit_code == 1
    assert f"Problem with {CHAT}: {locked} is not writable\n" in result.output
    assert tree(tmp_path) == {"a.jpg", CHAT}


def test_never_overwrites_chats(tmp_path: Path, make_photo: MakePhoto) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo(CHAT)
    existing = tmp_path / "chats" / "2025-09-18" / CHAT
    existing.parent.mkdir(parents=True)
    existing.write_bytes(JPEG)

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert (
        f"Problem with {CHAT}: chats/2025-09-18/{CHAT} already exists\n"
        in result.output
    )
    assert tree(tmp_path) == {"a.jpg", CHAT, f"chats/2025-09-18/{CHAT}"}
    assert existing.read_bytes() == JPEG


def test_leaves_some_files_alone(tmp_path: Path, make_photo: MakePhoto) -> None:
    (tmp_path / "album").mkdir()
    (tmp_path / "empty").mkdir()
    make_photo("album/a.jpg", CreateDate="2024:05:01 10:00:00")
    (tmp_path / ".localized").touch()
    (tmp_path / "link.jpg").symlink_to("album/a.jpg")
    before = tree(tmp_path)

    result = run(str(tmp_path))

    assert result.exit_code == 0
    assert tree(tmp_path) == before
    for name, reason in {
        "album": "not a file",
        "empty": "not a file",
        ".localized": "hidden",
        "link.jpg": "a link",
    }.items():
        assert f"Skipping {name}: {reason}\n" in result.output


def test_random_uses_date_created_and_stays_there(
    tmp_path: Path, make_photo: MakePhoto, make_video: MakeVideo
) -> None:
    photo = make_photo("undated.jpg")
    video = make_video("undated.mov", datetime(1904, 1, 1, tzinfo=UTC))
    modified = datetime(2025, 10, 1, 12).astimezone().timestamp()
    for path in photo, video:
        set_dates(path, CREATED)
        os.utime(path, (modified, modified))
    expected = {"random/2025-09-20/undated.jpg", "random/2025-09-20/undated.mov"}

    result = run(str(tmp_path))

    assert result.exit_code == 0, result.output
    assert tree(tmp_path) == expected
    assert run(str(tmp_path)).exit_code == 0
    assert tree(tmp_path) == expected


def test_empty_directory(tmp_path: Path) -> None:
    result = run(str(tmp_path))

    assert result.exit_code == 0
    assert "Reading 0 files" in result.output


def test_never_overwrites_photos(tmp_path: Path, make_photo: MakePhoto) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 09:00:00")
    make_photo("b.jpg", CreateDate="2024:05:01 10:00:00")
    existing = tmp_path / "2024-05-01" / "b.jpg"
    existing.parent.mkdir()
    existing.write_bytes(JPEG)

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert "Problem with b.jpg: 2024-05-01/b.jpg already exists\n" in result.output
    assert tree(tmp_path) == {"a.jpg", "b.jpg", "2024-05-01/b.jpg"}
    assert existing.read_bytes() == JPEG


def test_file_in_place_of_target_directory(
    tmp_path: Path, make_photo: MakePhoto
) -> None:
    make_photo("a.jpg", CreateDate="2024:04:01 10:00:00")
    make_photo("b.jpg", CreateDate="2024:05:01 10:00:00")
    (tmp_path / "2024-05-01").write_text("hello")

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert "Problem with b.jpg: 2024-05-01 is not a directory\n" in result.output
    assert tree(tmp_path) == {"a.jpg", "b.jpg", "2024-05-01"}


def test_target_directory_is_not_writable(
    tmp_path: Path, make_photo: MakePhoto
) -> None:
    make_photo("a.jpg", CreateDate="2024:04:01 10:00:00")
    make_photo("b.jpg", CreateDate="2024:05:01 10:00:00")
    directory = tmp_path / "2024-05-01"
    directory.mkdir(mode=0o555)

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert "Problem with b.jpg: 2024-05-01 is not writable\n" in result.output
    assert tree(tmp_path) == {"a.jpg", "b.jpg"}


@pytest.mark.parametrize("link", ["2024-05-01", "2024-05-01/b.jpg"])
def test_broken_link_in_place_of_target(
    link: str, tmp_path: Path, make_photo: MakePhoto
) -> None:
    make_photo("a.jpg", CreateDate="2024:04:01 10:00:00")
    make_photo("b.jpg", CreateDate="2024:05:01 10:00:00")
    path = tmp_path / link
    path.parent.mkdir(exist_ok=True)
    path.symlink_to("nowhere")

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert "Nothing was moved" in result.output
    assert tree(tmp_path) == {"a.jpg", "b.jpg"}
    assert path.is_symlink()


def test_first_move_fails(tmp_path: Path, make_photo: MakePhoto) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    tmp_path.chmod(0o555)
    try:
        result = run(str(tmp_path))
    finally:
        tmp_path.chmod(0o755)

    assert result.exit_code == 1
    assert "Everything was moved back\n" in result.output
    assert tree(tmp_path) == {"a.jpg"}


@pytest.mark.parametrize("error", [OSError("Disk unplugged"), KeyboardInterrupt()])
@pytest.mark.parametrize("failing", ["a.jpg", "b.jpg", CHAT, "._b.jpg"])
def test_moves_everything_back_if_moving_fails(  # noqa: PLR0913, PLR0917
    failing: str,
    error: BaseException,
    tmp_path: Path,
    make_photo: MakePhoto,
    monkeypatch: pytest.MonkeyPatch,
    trashed: Path,
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo("b.jpg", CreateDate="2024:06:01 10:00:00")
    (tmp_path / "._b.jpg").write_bytes(COMPANION)
    make_photo(CHAT)
    (tmp_path / "2024-06-01").mkdir()
    before = set(tmp_path.rglob("*"))
    rename = Path.rename

    def rename_or_fail(source: Path, target: Path) -> Path:
        if source == tmp_path / failing:
            raise error
        return rename(source, target)

    monkeypatch.setattr(Path, "rename", rename_or_fail)

    result = run(str(tmp_path))

    assert result.exit_code == 1
    reason = str(error) or "Interrupted"
    assert f"{reason}. Everything was moved back\n" in result.output
    assert set(tmp_path.rglob("*")) == before
    assert tree(trashed) == set()


def test_keeps_new_directory_if_something_else_is_in_it(
    tmp_path: Path, make_photo: MakePhoto, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")

    def write_and_fail(_source: Path, target: Path) -> Path:
        target.with_name("other.jpg").write_text("other")
        raise OSError("Disk unplugged")

    monkeypatch.setattr(Path, "rename", write_and_fail)

    result = run(str(tmp_path))

    assert "Everything was moved back\n" in result.output
    assert tree(tmp_path) == {"a.jpg", "2024-05-01/other.jpg"}


def test_says_if_new_directory_cannot_be_trashed(
    tmp_path: Path, make_photo: MakePhoto, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    monkeypatch.setattr(trash, "COMMAND", ("sh", "-c", "echo Full >&2; exit 1"))

    def fail(_source: Path, _target: Path) -> Path:
        raise OSError("Disk unplugged")

    monkeypatch.setattr(Path, "rename", fail)

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert "2024-05-01: an empty directory stays, Could not move" in result.output
    assert "Everything was moved back, but empty directories stay" in result.output
    assert tree(tmp_path) == {"a.jpg"}


@pytest.mark.parametrize("stopped_by", ["a.jpg", "b.jpg"])
def test_moves_everything_back_if_stopped(
    stopped_by: str,
    tmp_path: Path,
    make_photo: MakePhoto,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo("b.jpg", CreateDate="2024:05:01 10:00:00")
    rename = Path.rename

    def rename_and_stop(source: Path, target: Path) -> Path:
        if source == tmp_path / stopped_by:
            signal.raise_signal(signal.SIGINT)
        return rename(source, target)

    monkeypatch.setattr(Path, "rename", rename_and_stop)

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert "Interrupted. Everything was moved back\n" in result.output
    assert {path.name for path in tmp_path.iterdir()} == {"a.jpg", "b.jpg"}


def test_moves_nothing_if_there_is_an_impostor_of_a_companion(
    tmp_path: Path, make_photo: MakePhoto
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo("b.jpg", CreateDate="2024:05:01 10:00:00")
    (tmp_path / "._b.jpg").touch()

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert "Problem with b.jpg: ._b.jpg is named like a file where" in result.output
    assert tree(tmp_path) == {"a.jpg", "b.jpg", "._b.jpg"}


def test_companions_follow_their_files(tmp_path: Path, make_photo: MakePhoto) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    (tmp_path / "._a.jpg").write_bytes(COMPANION)
    (tmp_path / "._orphan.jpg").write_bytes(COMPANION)

    result = run(str(tmp_path))

    assert result.exit_code == 0
    assert tree(tmp_path) == {
        "2024-05-01/a.jpg",
        "2024-05-01/._a.jpg",
        "._orphan.jpg",
    }
    assert "Skipping ._a.jpg" not in result.output
    assert "Skipping ._orphan.jpg: hidden\n" in result.output


def test_moves_nothing_if_target_has_companion_without_a_file(
    tmp_path: Path, make_photo: MakePhoto
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo("b.jpg", CreateDate="2024:05:01 10:00:00")
    (tmp_path / "2024-05-01").mkdir()
    (tmp_path / "2024-05-01" / "._b.jpg").write_text("metadata")

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert "Problem with b.jpg: 2024-05-01/._b.jpg already exists\n" in result.output
    assert tree(tmp_path) == {"a.jpg", "b.jpg", "2024-05-01/._b.jpg"}


def test_moves_nothing_if_a_file_is_locked_in_finder(
    tmp_path: Path, make_photo: MakePhoto
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    photo = make_photo("b.jpg", CreateDate="2024:05:01 10:00:00")
    set_lock(photo, "uchg")
    try:
        result = run(str(tmp_path))
    finally:
        set_lock(photo, "nouchg")

    assert result.exit_code == 1
    assert "Problem with b.jpg: locked\n" in result.output
    assert tree(tmp_path) == {"a.jpg", "b.jpg"}


def test_does_not_overwrite_a_file_which_appears_while_sorting(
    tmp_path: Path, make_photo: MakePhoto, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo("b.jpg", CreateDate="2024:05:01 10:00:00")
    appeared = tmp_path / "2024-05-01" / "b.jpg"
    rename = Path.rename

    def rename_and_write(source: Path, target: Path) -> Path:
        appeared.write_text("appeared")
        return rename(source, target)

    monkeypatch.setattr(Path, "rename", rename_and_write)

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert "already exists. Everything was moved back" in result.output
    assert appeared.read_text() == "appeared"
    assert (tmp_path / "b.jpg").exists()


def test_separates_damaged_files(
    tmp_path: Path, make_photo: MakePhoto, make_video: MakeVideo
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    video = make_video("cut.mov", datetime(2024, 5, 1, 10, 0, tzinfo=UTC))
    with video.open("ab") as file:
        # Says it's 1000 bytes long, but ends much earlier
        file.write(struct.pack(">I4s", 1000, b"mdat") + bytes(8))
    (tmp_path / "cut.jpg").write_bytes(JPEG[:40])
    (tmp_path / "empty.jpg").touch()
    (tmp_path / "empty.txt").touch()
    (tmp_path / "zeros.jpg").write_bytes(bytes(1000))
    (tmp_path / "half zeros.jpg").write_bytes(bytes(100_000) + b"hello")
    (tmp_path / "binary.txt").write_bytes(b"\x00\x01\x02\x03")

    result = run(str(tmp_path))

    assert result.exit_code == 0
    assert tree(tmp_path) == {
        "2024-05-01/a.jpg",
        "damaged/cut.mov",
        "damaged/cut.jpg",
        "damaged/empty.jpg",
        "damaged/empty.txt",
        "damaged/zeros.jpg",
        "damaged/half zeros.jpg",
        "damaged/binary.txt",
    }


def test_moves_nothing_if_a_file_cannot_be_read(
    tmp_path: Path, make_photo: MakePhoto
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo("locked.jpg", CreateDate="2024:05:01 10:00:00").chmod(0)

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert "Error opening file" in result.output
    assert tree(tmp_path) == {"a.jpg", "locked.jpg"}


def test_moves_nothing_if_a_date_is_bad(tmp_path: Path, make_photo: MakePhoto) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo("bad.jpg", CreateDate="2024:13:45 99:00:00")
    (tmp_path / "empty.jpg").touch()

    result = run(str(tmp_path))

    assert result.exit_code == 1
    assert tree(tmp_path) == {"a.jpg", "bad.jpg", "empty.jpg"}
    assert "Could not parse date '2024:13:45 99:00:00'" in result.output


def test_real_rules(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(__main__, "ALLOWED_DIRS", ALLOWED_DIRS)

    # On macOS, /tmp is a link
    for path in ("/tmp", "/tmp/cindy/a", "/Users/honza/Code/cindy/a"):  # noqa: S108
        check_place(Path(path), "sort", force=False)
    for path in ("/", "/Users/honza", "/Users/honza/Code/other"):
        with pytest.raises(ClickException, match="Refusing to sort"):
            check_place(Path(path), "sort", force=False)


@pytest.mark.usefixtures("_refused")
def test_refuses_other_directories(
    tmp_path: Path, make_photo: MakePhoto, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")
    monkeypatch.chdir(tmp_path)

    for args in ([], [str(tmp_path)]):
        result = run(*args)

        assert result.exit_code == 1
        assert f"Refusing to sort {tmp_path.resolve()}" in result.output
        assert '"foto"' in result.output
        assert "--force" in result.output
        assert tree(tmp_path) == {"a.jpg"}


@pytest.mark.usefixtures("_refused")
def test_works_in_directory_with_photos_in_its_path(
    tmp_path: Path, make_photo: MakePhoto
) -> None:
    (tmp_path / "Moje Fotografie" / "new").mkdir(parents=True)
    make_photo("Moje Fotografie/new/a.jpg", CreateDate="2024:05:01 10:00:00")

    result = run(str(tmp_path / "Moje Fotografie" / "new"))

    assert result.exit_code == 0
    assert tree(tmp_path) == {"Moje Fotografie/new/2024-05-01/a.jpg"}


@pytest.mark.usefixtures("_refused")
def test_link_does_not_get_around_the_rules(
    tmp_path: Path, make_photo: MakePhoto
) -> None:
    (tmp_path / "secret").mkdir()
    make_photo("secret/a.jpg", CreateDate="2024:05:01 10:00:00")
    (tmp_path / "foto").symlink_to("secret")

    result = run(str(tmp_path / "foto"))

    assert result.exit_code == 1
    assert tree(tmp_path) == {"secret/a.jpg"}


@pytest.mark.usefixtures("_refused")
@pytest.mark.parametrize("option", ["-f", "--force"])
def test_force_needs_confirmation(
    option: str, tmp_path: Path, make_photo: MakePhoto, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")

    monkeypatch.setattr(touchid, "COMMAND", ("sh", "-c", "echo Canceled by user."))
    result = run(option, str(tmp_path))

    assert result.exit_code == 1
    assert "Canceled by user." in result.output
    assert tree(tmp_path) == {"a.jpg"}

    monkeypatch.setattr(touchid, "COMMAND", ("sh", "-c", "echo confirmed"))
    result = run(option, str(tmp_path))

    assert result.exit_code == 0
    assert tree(tmp_path) == {"2024-05-01/a.jpg"}


def test_force_does_not_ask_if_not_needed(
    tmp_path: Path, make_photo: MakePhoto
) -> None:
    make_photo("a.jpg", CreateDate="2024:05:01 10:00:00")

    result = run("--force", str(tmp_path))

    assert result.exit_code == 0
    assert tree(tmp_path) == {"2024-05-01/a.jpg"}


def test_leaves_logs_of_pulls(tmp_path: Path) -> None:
    log = tmp_path / "cindy-pull 2031-04-02 at 09.05.07.log"
    log.write_text("Downloaded IMG_1.HEIC\n")

    result = run(str(tmp_path))

    assert result.exit_code == 0, result.output
    assert f"Skipping {log.name}: a log of cindy pull" in result.output
    assert log.exists()


def test_leaves_incomplete_downloads_of_pulls(
    tmp_path: Path, make_photo: MakePhoto
) -> None:
    name = f"cindy-pull-{'0' * 32}.part"
    make_photo(name, CreateDate="2024:05:01 10:00:00")

    result = run(str(tmp_path))

    assert result.exit_code == 0, result.output
    assert f"Skipping {name}: an incomplete download of cindy pull" in result.output
    assert tree(tmp_path) == {name}


def test_sorts_undated_imports_by_creator_or_uuid(
    tmp_path: Path, make_photo: MakePhoto
) -> None:
    safari = "abcdef01-2345-4678-9abc-0123456789ab.jpg"
    anonymous = "abcdef02-2345-4678-9abc-0123456789ab.jpg"
    modified = datetime(2025, 9, 18, 12).astimezone().timestamp()
    for name, creator in [
        (safari, "com.apple.mobilesafari"),
        ("one.jpg", "net.whatsapp.WhatsApp"),
        ("two.jpg", "com.facebook.Messenger"),
        ("three.jpg", "ph.telegra.Telegraph"),
        ("four.jpg", "org.whispersystems.signal"),
        ("other.jpg", "com.apple.mobilesafari.extra"),
        ("fallback.jpg", "example.unknown"),
        (anonymous, None),
    ]:
        path = make_photo(name)
        if creator:
            subprocess.run(  # noqa: S603
                [
                    "/usr/bin/xattr",
                    "-w",
                    "com.apple.assetsd.creatorBundleID",
                    creator,
                    str(path),
                ],
                check=True,
            )
        app = "Signal" if name == "fallback.jpg" else "sharingd"
        subprocess.run(  # noqa: S603
            [
                "/usr/bin/xattr",
                "-w",
                "com.apple.quarantine",
                f"0081;68cb0f21;{app};",
                str(path),
            ],
            check=True,
        )
        os.utime(path, (modified, modified))
    set_dates(tmp_path / "other.jpg", CREATED)

    result = run(str(tmp_path))

    assert result.exit_code == 0
    assert tree(tmp_path) == {
        f"downloads/2025-09-18/{safari}",
        f"chats/2025-09-18/{anonymous}",
        "chats/2025-09-18/one.jpg",
        "chats/2025-09-18/two.jpg",
        "chats/2025-09-18/three.jpg",
        "chats/2025-09-18/four.jpg",
        "chats/2025-09-18/fallback.jpg",
        "random/2025-09-20/other.jpg",
    }
    for name, source in [
        (safari, "a file saved by Safari"),
        (anonymous, "a JPEG with a UUIDv4 file name"),
        ("one.jpg", "a file saved by WhatsApp"),
        ("two.jpg", "a file saved by Facebook Messenger"),
        ("three.jpg", "a file saved by Telegram"),
        ("four.jpg", "a file saved by Signal"),
    ]:
        line = next(
            line
            for line in result.output.splitlines()
            if line.startswith(f"Moving {name} to ")
        )
        assert "using FileModifyDate 2025:09:18 12:00:00" in line
        assert line.endswith(f" of {source}")


def test_moves_nothing_if_creator_cannot_be_read(
    tmp_path: Path, make_photo: MakePhoto, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_photo("dated.jpg", CreateDate="2024:05:01 10:00:00")
    make_photo("undated.jpg")
    script = (
        'if [ "$3" = com.apple.assetsd.creatorBundleID ]; '
        'then echo "Creator lookup failed" >&2; '
        'exit 1; fi; exec /usr/bin/xattr "$@"'
    )
    monkeypatch.setattr(quarantine, "COMMAND", ("sh", "-c", script, "sh"))

    result = run(str(tmp_path))

    assert isinstance(result.exception, RuntimeError)
    assert str(result.exception) == "xattr failed: Creator lookup failed"
    assert tree(tmp_path) == {"dated.jpg", "undated.jpg"}
