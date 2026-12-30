"""Runs whole merges on temporary directories, with a made-up Trash"""

import filecmp
import os
import signal
import stat
import subprocess
from pathlib import Path

import pytest
from click.testing import CliRunner, Result
from conftest import set_lock

from cindy import __main__, touchid, transaction, trash
from cindy.__main__ import main
from cindy.pull import format_size, is_log_name


def run(*args: str | Path) -> Result:
    return CliRunner().invoke(main, ["merge", *map(str, args)])


def write(directory: Path, files: dict[str, str]) -> None:
    for name, content in files.items():
        path = directory / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)


def read(directory: Path) -> dict[str, str]:
    return {
        str(path.relative_to(directory)): path.read_text()
        for path in directory.rglob("*")
        if path.is_file()
    }


@pytest.fixture(autouse=True)
def _allowed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Allow the test's directory, and make sure no test asks for a real finger"""
    monkeypatch.setattr(__main__, "ALLOWED_DIRS", (tmp_path,))
    monkeypatch.setattr(touchid, "COMMAND", ("sh", "-c", "echo Not expected"))


@pytest.fixture
def source(tmp_path: Path) -> Path:
    path = tmp_path.resolve() / "from"
    path.mkdir()
    return path


@pytest.fixture
def target(tmp_path: Path) -> Path:
    path = tmp_path.resolve() / "to"
    path.mkdir()
    return path


def test_merges_directories(source: Path, target: Path, trashed: Path) -> None:
    write(
        source,
        {
            "new.jpg": "new",
            ".hidden": "hidden",
            ".DS_Store": "finder",
            "same.jpg": "same",
            "both/deep/x.jpg": "from x",
            "both/deep/x (2).jpg": "from x2",
            "both/deep/same.jpg": "same",
            "only/here/y.jpg": "y",
        },
    )
    (source / "only" / "empty").mkdir()
    write(
        target,
        {
            "same.jpg": "same",
            ".DS_Store": "other",
            "both/deep/x.jpg": "to x",
            "both/deep/same.jpg": "same",
            "both/z.jpg": "z",
        },
    )

    result = run(source, target)

    assert result.exit_code == 0, result.output
    assert read(target) == {
        "new.jpg": "new",
        ".hidden": "hidden",
        "same.jpg": "same",
        ".DS_Store": "other",
        "both/deep/x.jpg": "to x",
        "both/deep/x (2).jpg": "from x2",
        "both/deep/x (3).jpg": "from x",
        "both/deep/same.jpg": "same",
        "both/z.jpg": "z",
        "only/here/y.jpg": "y",
    }
    assert (target / "only" / "empty").is_dir()
    assert not source.exists()
    assert read(trashed) == {
        "from/.DS_Store": "finder",
        "from/same.jpg": "same",
        "from/both/deep/same.jpg": "same",
    }
    assert "Moving both/deep/x.jpg to both/deep/x (3).jpg, using" in result.output
    assert "Trashing same.jpg, the target has the same file\n" in result.output


def test_dry_run_changes_nothing(source: Path, target: Path, trashed: Path) -> None:
    write(
        source,
        {"new.jpg": "new", "both/x.jpg": "from", "both/same.jpg": "same"},
    )
    write(target, {"both/x.jpg": "to", "both/same.jpg": "same"})
    before = read(source), read(target)

    result = run(source, target, "--dry-run")

    assert result.exit_code == 0, result.output
    assert result.output.splitlines() == [
        f"Merging {source} into {target}",
        (
            "Would move both/x.jpg to both/x (2).jpg, "
            "using a new name, x.jpg is a different file"
        ),
        "Would move new.jpg to new.jpg, using the same name",
        "Would trash both/same.jpg, the target has the same file",
        f"Would move {source} to the Trash",
        "Dry run, nothing was moved",
    ]
    assert (read(source), read(target)) == before
    assert not read(trashed)


def offload(monkeypatch: pytest.MonkeyPatch, *paths: Path) -> None:
    """Make files look like they're only in iCloud"""
    original = Path.lstat

    def lstat(path: Path) -> os.stat_result:
        info = original(path)
        if path in paths:
            return os.stat_result(info, {"st_flags": stat.SF_DATALESS})
        return info

    monkeypatch.setattr(Path, "lstat", lstat)


def test_dry_run_does_not_download(
    source: Path, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(source, {"a/x.jpg": "same", "y.jpg": "from", "z.jpg": "longer", "l.jpg": "l"})
    write(target, {"a/x.jpg": "same", "y.jpg": "to y", "z.jpg": "z", "l.jpg": "l"})
    # Offloaded in the target, in the source, and with another size
    offload(monkeypatch, target / "a/x.jpg", source / "y.jpg", target / "z.jpg")
    compared = []
    original = filecmp.cmp

    def cmp(path: Path, other: Path, *, shallow: bool) -> bool:
        compared.append(path)
        return original(path, other, shallow=shallow)

    monkeypatch.setattr(filecmp, "cmp", cmp)

    result = run(source, target, "--dry-run")

    assert result.exit_code == 0, result.output
    assert compared == [source / "l.jpg"]
    reason = (
        "the target has a file of the same size, "
        "but comparing them needs a download from iCloud"
    )
    assert result.output.splitlines()[1:] == [
        "Would move z.jpg to z (2).jpg, using a new name, z.jpg is a different file",
        "Would trash l.jpg, the target has the same file",
        f"Would trash or rename a/x.jpg, {reason}",
        f"Would trash or rename y.jpg, {reason}",
        f"Would download from iCloud to compare: 2 ({format_size(8)})",
        f"Would move {source} to the Trash",
        "Dry run, nothing was moved",
    ]


def test_says_what_it_downloads(
    source: Path, target: Path, trashed: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(source, {"a/x.jpg": "same", "y.jpg": "from", "z.jpg": "longer", "l.jpg": "l"})
    write(target, {"a/x.jpg": "same", "y.jpg": "to y", "z.jpg": "z", "l.jpg": "l"})
    offload(monkeypatch, target / "a/x.jpg", source / "y.jpg", target / "z.jpg")

    result = run(source, target)

    assert result.exit_code == 0, result.output
    assert [line for line in result.output.splitlines() if "Downloading" in line] == [
        f"Downloading a/x.jpg from iCloud to compare it ({format_size(4)})",
        f"Downloading y.jpg from iCloud to compare it ({format_size(4)})",
    ]
    assert read(target) == {
        "a/x.jpg": "same",
        "y.jpg": "to y",
        "y (2).jpg": "from",
        "z.jpg": "z",
        "z (2).jpg": "longer",
        "l.jpg": "l",
    }
    assert read(trashed) == {"from/a/x.jpg": "same", "from/l.jpg": "l"}


def test_dry_run_finds_problems(source: Path, target: Path) -> None:
    write(source, {"new.jpg": "new", "x": "file"})
    write(target, {"x/y.jpg": "y"})

    result = run(source, target, "--dry-run")

    assert result.exit_code == 1
    assert f"Problem with {source / 'x'}: not the same kind" in result.output
    assert "Would" not in result.output
    assert read(source) == {"new.jpg": "new", "x": "file"}
    assert read(target) == {"x/y.jpg": "y"}


def test_renamed_file_is_the_very_same_file(source: Path, target: Path) -> None:
    write(source, {"x.jpg": "from"})
    write(target, {"x.jpg": "to"})
    os.utime(source / "x.jpg", (1_000_000, 1_000_000))
    before = (source / "x.jpg").stat()

    run(source, target)

    after = (target / "x (2).jpg").stat()
    assert (after.st_ino, after.st_mtime_ns) == (before.st_ino, before.st_mtime_ns)


def test_same_size_and_time_do_not_make_files_identical(
    source: Path, target: Path
) -> None:
    write(source, {"x.jpg": "aaa"})
    write(target, {"x.jpg": "bbb"})
    for path in source, target:
        os.utime(path / "x.jpg", (1_000_000, 1_000_000))

    run(source, target)

    assert read(target) == {"x.jpg": "bbb", "x (2).jpg": "aaa"}


def test_accepts_relative_paths(
    source: Path, target: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(source, {"x.jpg": "x"})
    monkeypatch.chdir(tmp_path)

    result = run("from", "to")

    assert result.exit_code == 0
    assert read(target) == {"x.jpg": "x"}
    assert not source.exists()


def test_refuses_overlapping_directories(source: Path, tmp_path: Path) -> None:
    write(source, {"a/x.jpg": "x"})
    (tmp_path / "link").symlink_to(source)

    for args, message in {
        (source, source): "Both are the same directory",
        (source, tmp_path / "link"): "Both are the same directory",
        (source, source / "a"): "is inside",
        (source / "a", source): "is inside",
    }.items():
        result = run(*args)

        assert result.exit_code == 1
        assert message in result.output
        assert read(source) == {"a/x.jpg": "x"}


def test_refuses_the_same_directory_in_another_case(
    source: Path, tmp_path: Path
) -> None:
    write(source, {"x.jpg": "x"})
    other = tmp_path / "FROM"
    if not other.exists():
        pytest.skip("needs a file system which ignores case")

    result = run(source, other)

    assert "Both are the same directory" in result.output
    assert read(source) == {"x.jpg": "x"}


def test_refuses_another_disk(
    source: Path, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(source, {"x.jpg": "x"})
    original = Path.stat

    def stat_on_another_disk(
        path: Path, *, follow_symlinks: bool = True
    ) -> os.stat_result:
        result = original(path, follow_symlinks=follow_symlinks)
        if path != target.resolve():
            return result
        return os.stat_result((*result[:2], result.st_dev + 1, *result[3:10]))

    monkeypatch.setattr(Path, "stat", stat_on_another_disk)

    result = run(source, target)

    assert result.exit_code == 1
    assert "different disk" in result.output
    assert read(source) == {"x.jpg": "x"}


@pytest.mark.parametrize("linked", ["from", "to"])
def test_links_are_a_problem(linked: str, source: Path, target: Path) -> None:
    write(source, {"a.jpg": "a"})
    link, other = (source, target) if linked == "from" else (target, source)
    (other / "album").mkdir()
    (link / "album").symlink_to(other / "album")

    result = run(source, target)

    assert result.exit_code == 1
    assert "album: a link, here or in the target directory\n" in result.output
    assert read(source) == {"a.jpg": "a"}


@pytest.mark.parametrize("directory", ["from", "to"])
def test_file_in_place_of_directory(directory: str, source: Path, target: Path) -> None:
    write(source, {"a.jpg": "a"})
    file = target if directory == "from" else source
    write(file, {"album": "file"})
    write(source if directory == "from" else target, {"album/x.jpg": "x"})
    before = read(source), read(target)

    result = run(source, target)

    assert result.exit_code == 1
    assert "album: not the same kind as in the target\n" in result.output
    assert (read(source), read(target)) == before


@pytest.mark.parametrize("name", ["both", "both/x.jpg"])
def test_moves_nothing_if_something_cannot_be_read(
    name: str, source: Path, target: Path
) -> None:
    write(source, {"a.jpg": "a", "both/x.jpg": "x"})
    write(target, {"both/x.jpg": "y"})
    path = source / name
    mode = path.stat().st_mode
    path.chmod(0)
    try:
        result = run(source, target)
    finally:
        path.chmod(mode)

    assert result.exit_code == 1
    assert "Permission denied" in result.output
    assert read(target) == {"both/x.jpg": "y"}


@pytest.mark.parametrize("locked", ["from", "to"])
def test_moves_nothing_if_a_directory_is_not_writable(
    locked: str, source: Path, target: Path
) -> None:
    write(source, {"a.jpg": "a", "both/x.jpg": "x", "both/same.jpg": "same"})
    write(target, {"both/same.jpg": "same"})
    path = (source if locked == "from" else target) / "both"
    path.chmod(0o555)
    try:
        result = run(source, target)
    finally:
        path.chmod(0o755)

    assert result.exit_code == 1
    assert f"Problem with {path.resolve()}: locked or not writable\n" in result.output
    assert read(target) == {"both/same.jpg": "same"}


def test_moves_nothing_if_a_whole_directory_cannot_be_moved(
    source: Path, target: Path
) -> None:
    write(source, {"a.jpg": "a", "only/x.jpg": "x"})
    (source / "only").chmod(0o555)
    try:
        result = run(source, target)
    finally:
        (source / "only").chmod(0o755)

    assert result.exit_code == 1
    assert "only: locked or not writable\n" in result.output
    assert read(target) == {}


@pytest.mark.parametrize("locked", ["b.jpg", "both", "."])
def test_moves_nothing_if_something_is_locked_in_finder(
    locked: str, source: Path, target: Path
) -> None:
    write(source, {"a.jpg": "a", "b.jpg": "from", "both/x.jpg": "x"})
    write(target, {"b.jpg": "to", "both/y.jpg": "y"})
    set_lock(source / locked, "uchg")
    try:
        result = run(source, target)
    finally:
        set_lock(source / locked, "nouchg")

    assert result.exit_code == 1
    assert "locked or not writable\n" in result.output
    assert read(target) == {"b.jpg": "to", "both/y.jpg": "y"}


def test_does_not_overwrite_a_file_which_appears_during_the_merge(
    source: Path, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(source, {"a.jpg": "a", "b.jpg": "b"})
    rename = Path.rename

    def rename_and_write(path: Path, new_path: Path) -> Path:
        write(target, {"b.jpg": "appeared"})
        return rename(path, new_path)

    monkeypatch.setattr(Path, "rename", rename_and_write)

    result = run(source, target)

    assert result.exit_code == 1
    assert "b.jpg already exists. Everything was moved back" in result.output
    assert read(source) == {"a.jpg": "a", "b.jpg": "b"}
    assert read(target) == {"b.jpg": "appeared"}


@pytest.mark.parametrize("link", [True, False])
def test_does_not_trash_what_appears_during_the_merge(
    link: bool,  # noqa: FBT001
    source: Path,
    target: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write(source, {"a.jpg": "a"})
    rename = Path.rename

    def rename_and_add(path: Path, new_path: Path) -> Path:
        late = source / "late"
        if link and not late.is_symlink():
            late.symlink_to(target)
        elif not link:
            late.write_text("late")
        return rename(path, new_path)

    monkeypatch.setattr(Path, "rename", rename_and_add)

    result = run(source, target)

    assert result.exit_code == 1
    assert "late appeared during the merge" in result.output
    assert os.path.lexists(source / "late")
    assert (source / "a.jpg").read_text() == "a"
    assert read(target) == {}


def test_does_not_trash_what_cannot_be_listed(
    source: Path, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(source, {"both/x.jpg": "x"})
    write(target, {"both/y.jpg": "y"})
    rename = Path.rename

    def rename_and_lock(path: Path, new_path: Path) -> Path:
        if path.parent.stat().st_mode & 0o777:
            result = rename(path, new_path)
            path.parent.chmod(0)
            return result
        path.parent.chmod(0o755)
        return rename(path, new_path)

    monkeypatch.setattr(Path, "rename", rename_and_lock)
    try:
        result = run(source, target)
    finally:
        (source / "both").chmod(0o755)

    assert result.exit_code == 1
    assert "Permission denied" in result.output
    assert source.is_dir()


def snapshot(directory: Path) -> dict[str, tuple[int, int]]:
    """Tell files apart by what stays the same when they're only moved"""
    return {
        str(path.relative_to(directory)): (path.lstat().st_ino, path.lstat().st_size)
        for path in directory.rglob("*")
    }


FROM = {
    "a.jpg": "a",
    "._a.jpg": "\x00\x05\x16\x07 metadata",
    "both/same.jpg": "same",
    "both/x.jpg": "from",
    "both/z.jpg": "z",
    "only/deep/y.jpg": "y",
}
TO = {"both/same.jpg": "same", "both/x.jpg": "to"}


@pytest.mark.parametrize("failing", range(1, 6))
@pytest.mark.parametrize("error", [OSError("Unplugged"), KeyboardInterrupt()])
def test_moves_everything_back_if_any_move_fails(  # noqa: PLR0913, PLR0917
    failing: int,
    error: BaseException,
    source: Path,
    target: Path,
    trashed: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write(source, FROM)
    write(target, TO)
    snapshots = snapshot(source), snapshot(target)
    rename = Path.rename
    count = 0

    def rename_or_fail(path: Path, new_path: Path) -> Path:
        nonlocal count
        count += 1
        if count != failing:
            return rename(path, new_path)
        raise error

    monkeypatch.setattr(Path, "rename", rename_or_fail)

    result = run(source, target)

    assert count >= failing
    assert result.exit_code == 1
    assert "Everything was moved back\n" in result.output
    assert (snapshot(source), snapshot(target)) == snapshots
    assert read(trashed) == {}


@pytest.mark.parametrize("number", transaction.SIGNALS)
def test_moves_everything_back_if_stopped(
    number: signal.Signals,
    source: Path,
    target: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write(source, FROM)
    write(target, TO)
    snapshots = snapshot(source), snapshot(target)
    handlers = [signal.getsignal(number) for number in transaction.SIGNALS]
    rename = Path.rename

    def rename_and_stop(path: Path, new_path: Path) -> Path:
        # Repeatedly, so also while moving back
        result = rename(path, new_path)
        signal.raise_signal(number)
        return result

    monkeypatch.setattr(Path, "rename", rename_and_stop)

    result = run(source, target)

    assert "Interrupted. Everything was moved back\n" in result.output
    assert (snapshot(source), snapshot(target)) == snapshots
    assert [signal.getsignal(number) for number in transaction.SIGNALS] == handlers


def test_says_what_could_not_be_moved_back(
    source: Path, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(source, {"a.jpg": "a", "b.jpg": "b", "c.jpg": "c"})
    rename = Path.rename

    def rename_or_fail(path: Path, new_path: Path) -> Path:
        if path == source / "c.jpg" or path == target / "b.jpg":
            raise OSError("Unplugged")
        return rename(path, new_path)

    monkeypatch.setattr(Path, "rename", rename_or_fail)

    result = run(source, target)

    assert result.exit_code == 1
    assert f"Problem with {target / 'b.jpg'}: belongs to {source / 'b.jpg'}, but " in (
        result.output
    )
    assert "Some files couldn't be moved back, see above\n" in result.output
    assert read(source) == {"a.jpg": "a", "c.jpg": "c"}
    assert read(target) == {"b.jpg": "b"}


def test_needs_trash_before_it_moves_anything(
    source: Path, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(source, {"x.jpg": "x"})
    monkeypatch.setattr(trash, "COMMAND", ("/nowhere/trash",))

    result = run(source, target)

    assert result.exit_code == 1
    assert "Needs /nowhere/trash" in result.output
    assert read(source) == {"x.jpg": "x"}


@pytest.mark.parametrize(
    ("script", "reason"), [("echo Full >&2; exit 1", "Full"), ("true", "still there")]
)
def test_says_if_trash_fails(
    script: str,
    reason: str,
    source: Path,
    target: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write(source, {"x.jpg": "x", "new.jpg": "new"})
    write(target, {"x.jpg": "x"})
    monkeypatch.setattr(trash, "COMMAND", ("sh", "-c", script))

    result = run(source, target)

    assert result.exit_code == 1
    assert reason in result.output
    assert read(source) == {"x.jpg": "x", "new.jpg": "new"}
    assert read(target) == {"x.jpg": "x"}


@pytest.mark.parametrize("allowed", ["from", "to"])
def test_both_directories_must_be_allowed(
    allowed: str,
    source: Path,
    target: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write(source, {"x.jpg": "x"})
    monkeypatch.setattr(__main__, "ALLOWED_DIRS", (tmp_path / allowed,))

    result = run(source, target)

    refused = target if allowed == "from" else source
    assert result.exit_code == 1
    assert f"Refusing to merge {refused.resolve()}" in result.output
    assert read(source) == {"x.jpg": "x"}

    monkeypatch.setattr(touchid, "COMMAND", ("sh", "-c", "echo confirmed"))
    result = run("--force", source, target)

    assert result.exit_code == 0
    assert read(target) == {"x.jpg": "x"}


def test_keeps_extended_attributes(source: Path, target: Path) -> None:
    write(source, {"x.jpg": "from"})
    write(target, {"x.jpg": "to"})
    xattr = "/usr/bin/xattr"
    subprocess.run(  # noqa: S603
        [xattr, "-w", "example", "value", str(source / "x.jpg")], check=True
    )

    run(source, target)

    result = subprocess.run(  # noqa: S603
        [xattr, "-p", "example", str(target / "x (2).jpg")],
        check=True,
        capture_output=True,
        encoding="utf-8",
    )
    assert result.stdout == "value\n"


COMPANION = "\x00\x05\x16\x07 metadata of "


def test_companions_follow_their_files(
    source: Path, target: Path, trashed: Path
) -> None:
    write(
        source,
        {
            "new.jpg": "new",
            "._new.jpg": COMPANION + "new",
            "x.jpg": "from",
            "._x.jpg": COMPANION + "x",
            "same.jpg": "same",
            "._same.jpg": COMPANION + "same",
            "._orphan.jpg": COMPANION + "orphan",
            "._": COMPANION,
        },
    )
    write(target, {"x.jpg": "to", "same.jpg": "same", "._same.jpg": "other"})

    result = run(source, target)

    assert result.exit_code == 0, result.output
    assert read(target) == {
        "new.jpg": "new",
        "._new.jpg": COMPANION + "new",
        "x.jpg": "to",
        "x (2).jpg": "from",
        "._x (2).jpg": COMPANION + "x",
        "same.jpg": "same",
        "._same.jpg": "other",
        "._orphan.jpg": COMPANION + "orphan",
        "._": COMPANION,
    }
    assert read(trashed) == {
        "from/same.jpg": "same",
        "from/._same.jpg": COMPANION + "same",
    }


def test_impostors_of_companions_are_a_problem(source: Path, target: Path) -> None:
    write(source, {"x": COMPANION, "._x/y": "y", "z": "z", "t": "t", "._t": "text"})
    (source / "._z").symlink_to("x")

    result = run(source, target)

    assert result.exit_code == 1
    assert result.output.count("Problem with") == 3
    for name in "._x", "._z", "._t":
        assert f"{name}: named like a file where macOS keeps metadata" in result.output
    assert read(target) == {}


@pytest.mark.parametrize("name", ["a.jpg", "._a.jpg"])
def test_undo_does_not_overwrite_what_appears_during_the_merge(
    name: str, source: Path, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(source, {"a.jpg": "a", "b.jpg": "b"})
    rename = Path.rename

    def rename_or_fail(path: Path, new_path: Path) -> Path:
        if path.name == "b.jpg":
            write(source, {name: "appeared"})
            raise OSError("Unplugged")
        return rename(path, new_path)

    monkeypatch.setattr(Path, "rename", rename_or_fail)

    result = run(source, target)

    assert result.exit_code == 1
    assert f"but {source / name} already exists\n" in result.output
    assert "Some files couldn't be moved back" in result.output
    assert read(source) == {name: "appeared", "b.jpg": "b"}
    assert read(target) == {"a.jpg": "a"}


def test_undo_does_not_overwrite_a_new_companion(
    source: Path, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(source, {"a.jpg": "a", "._a.jpg": COMPANION + "old", "b.jpg": "b"})
    rename = Path.rename

    def rename_or_fail(path: Path, new_path: Path) -> Path:
        if path.name == "b.jpg":
            write(source, {"._a.jpg": COMPANION + "new"})
            raise OSError("Unplugged")
        return rename(path, new_path)

    monkeypatch.setattr(Path, "rename", rename_or_fail)

    result = run(source, target)

    assert result.exit_code == 1
    assert f"but {source / '._a.jpg'} already exists\n" in result.output
    assert "Some files couldn't be moved back" in result.output
    assert read(source)["._a.jpg"] == COMPANION + "new"
    assert read(target) == {"._a.jpg": COMPANION + "old"}


def test_stopping_while_trashing_is_too_late(
    source: Path, target: Path, trashed: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(source, {"new.jpg": "new", "same.jpg": "same"})
    write(target, {"same.jpg": "same"})
    script = 'mv "$1" "$0" && kill -INT $PPID'
    monkeypatch.setattr(trash, "COMMAND", ("sh", "-c", script, str(trashed)))

    result = run(source, target)

    assert result.exit_code == 0
    assert "to the Trash\n" in result.output
    assert read(target) == {"new.jpg": "new", "same.jpg": "same"}
    assert read(trashed) == {"from/same.jpg": "same"}


def test_companion_moved_by_the_system(
    source: Path, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    write(source, {"x.jpg": "x", "._x.jpg": COMPANION})
    rename = Path.rename

    def rename_like_exfat(path: Path, new_path: Path) -> Path:
        rename(path.with_name("._x.jpg"), new_path.with_name("._x.jpg"))
        return rename(path, new_path)

    monkeypatch.setattr(Path, "rename", rename_like_exfat)

    result = run(source, target)

    assert result.exit_code == 0, result.output
    assert read(target) == {"x.jpg": "x", "._x.jpg": COMPANION}


def test_does_not_overwrite_companion_without_a_file(
    source: Path, target: Path
) -> None:
    write(source, {"x.jpg": "x"})
    write(target, {"._x.jpg": COMPANION})

    result = run(source, target)

    assert result.exit_code == 1
    assert (
        "x.jpg: the target has its ._ file, but not the file itself\n" in result.output
    )
    assert read(source) == {"x.jpg": "x"}


def test_help_lists_commands() -> None:
    result = CliRunner().invoke(main, ["--help"])

    assert result.exit_code == 0
    assert "merge" in result.output
    assert "sort" in result.output


def test_merges_logs_of_pulls(source: Path, target: Path) -> None:
    name = "cindy-pull 2031-04-02 at 09.05.07.log"
    write(source, {name: "one run"})
    write(target, {name: "another run"})

    result = run(source, target)

    assert result.exit_code == 0, result.output
    numbered = "cindy-pull 2031-04-02 at 09.05.07 (2).log"
    assert read(target) == {name: "another run", numbered: "one run"}
    assert is_log_name(numbered)
