"""Run todo on local files, simulating offload with macOS stat flags"""

import ctypes
import os
import stat
from collections.abc import Iterator
from pathlib import Path
from typing import BinaryIO, Literal

import click
import pytest
from click.testing import CliRunner, Result
from conftest import set_lock

from cindy import __main__, folders, touchid, transaction
from cindy.__main__ import main


def run(salad: Path, collection: Path, *options: str) -> Result:
    return CliRunner().invoke(main, ["todo", str(salad), str(collection), *options])


@pytest.fixture(autouse=True)
def _allowed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(__main__, "ALLOWED_DIRS", (tmp_path,))
    monkeypatch.setattr(touchid, "COMMAND", ("sh", "-c", "echo Not expected"))


@pytest.fixture
def salad(tmp_path: Path) -> Path:
    path = tmp_path.resolve() / "salad"
    path.mkdir()
    return path


@pytest.fixture
def collection(tmp_path: Path) -> Path:
    path = tmp_path.resolve() / "collection"
    path.mkdir()
    return path


def offload(monkeypatch: pytest.MonkeyPatch, *paths: Path) -> None:
    original = Path.lstat

    def lstat(path: Path) -> os.stat_result:
        info = original(path)
        if path in paths:
            return os.stat_result(info, {"st_flags": stat.SF_DATALESS})
        return info

    monkeypatch.setattr(Path, "lstat", lstat)


def policy() -> int:
    return int(ctypes.CDLL(None).getiopolicy_np(3, 1))


def test_mixed_matches(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    album = collection / "year" / "album"
    album.mkdir(parents=True)
    (salad / "a.jpg").write_bytes(b"aaa")
    (salad / "b.jpg").write_bytes(b"bbb")
    (salad / "c.jpg").write_bytes(b"ccc")
    (album / "other.jpg").write_bytes(b"aaa")
    (album / "c.jpg").write_bytes(b"xxx")
    (collection / "a.jpg").write_bytes(b"zzz")
    (collection / "B (2).JPG").write_bytes(b"yyy")
    offload(monkeypatch, collection / "a.jpg", collection / "B (2).JPG")
    original_open = Path.open
    original_echo = click.echo
    events: list[str] = []

    def record(path: Path, mode: Literal["rb"]) -> BinaryIO:
        assert policy() == 1
        if path.is_relative_to(collection):
            events.append(path.name)
        return original_open(path, mode)

    def echo(message: str, *, err: bool = False) -> None:
        if "Warning" in message:
            events.append("warning")
        original_echo(message, err=err)

    monkeypatch.setattr(Path, "open", record)
    monkeypatch.setattr(click, "echo", echo)
    before = policy()
    result = run(salad, collection)
    assert policy() == before
    assert result.exit_code == 0, result.output
    assert events[0] == "warning"
    assert "B (2).JPG" not in events
    assert "a.jpg" not in events
    assert "year/album/other.jpg (same by bytes)" in result.output
    assert "B (2).JPG (same by metadata)" in result.output
    assert result.output.endswith(
        "Done: 2 files (1 by bytes, 1 by metadata)\nTodo: 1 file\n"
    )
    assert sorted(p.name for p in (salad / "done").iterdir()) == ["a.jpg", "b.jpg"]
    assert (salad / "todo/c.jpg").is_file()
    assert (album / "other.jpg").is_file()
    assert (collection / "a.jpg").is_file()


def test_offloaded_salad_file_matches_by_metadata(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (salad / "a.jpg").write_bytes(b"abc")
    (collection / "a.jpg").write_bytes(b"def")
    offload(monkeypatch, salad / "a.jpg")
    opened: list[str] = []
    original = Path.open

    def record(path: Path, mode: Literal["rb"]) -> BinaryIO:
        opened.append(path.name)
        return original(path, mode)

    monkeypatch.setattr(Path, "open", record)
    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert "Warning: offloaded files" in result.output
    assert "a.jpg (same by metadata)" in result.output
    assert opened == []
    assert (salad / "done/a.jpg").is_file()

    (salad / "done/a.jpg").rename(salad / "a.jpg")
    result = run(salad, collection, "--compare-bytes")
    assert result.exit_code == 0, result.output
    assert "Warning" not in result.output
    assert (salad / "todo/a.jpg").is_file()


def test_forced_reads_only_same_size_and_stops_at_match(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (salad / "x").write_bytes(b"abc")
    (collection / "x").write_bytes(b"def")
    (collection / "y").write_bytes(b"abc")
    (collection / "z").write_bytes(b"abc")
    (collection / "big").write_bytes(b"abcd")
    offload(monkeypatch, *collection.iterdir())
    opened: list[str] = []
    original = Path.open

    def record(path: Path, mode: Literal["rb"]) -> BinaryIO:
        if path.parent == collection:
            opened.append(path.name)
        return original(path, mode)

    monkeypatch.setattr(Path, "open", record)
    result = run(salad, collection, "--compare-bytes", "--dry-run")
    assert result.exit_code == 0, result.output
    assert "Warning" not in result.output
    assert opened == ["x", "y"]
    assert "y (same by bytes)" in result.output
    assert list(salad.iterdir()) == [salad / "x"]


def test_late_eviction(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (salad / "a").write_bytes(b"x")
    copy = collection / "b"
    copy.write_bytes(b"x")
    original = Path.open

    def evict(path: Path, mode: Literal["rb"]) -> BinaryIO:
        if path == copy:
            assert policy() == 1
            raise OSError("evicted")
        return original(path, mode)

    monkeypatch.setattr(Path, "open", evict)
    before = policy()
    result = run(salad, collection)
    assert policy() == before
    assert result.exit_code == 1
    assert "evicted" in result.output
    assert list(salad.iterdir()) == [salad / "a"]


def test_empty_and_rerun(salad: Path, collection: Path) -> None:
    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert result.output.endswith("Done: 0 files\nTodo: 0 files\n")
    (salad / "done/old").write_bytes(b"old")
    (salad / "todo/old").write_bytes(b"old")
    (salad / "new").write_bytes(b"new")
    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert (salad / "todo/new").is_file()
    assert (salad / "todo/old").is_file()
    assert (salad / "done/old").is_file()


def test_exclusions_and_companions(salad: Path, collection: Path) -> None:
    log = "cindy-pull 2031-04-02 at 09.05.07.log"
    partial = "cindy-pull-" + "0" * 32 + ".part"
    for root in (salad, collection):
        for name in (log, partial, ".hidden"):
            (root / name).write_bytes(b"abc")
        (root / "link").symlink_to(salad / "x")
        os.mkfifo(root / "fifo")
    (salad / "album").mkdir()
    (collection / ".album").mkdir()
    (collection / ".album/x").write_bytes(b"abc")
    (salad / "x").write_bytes(b"abc")
    (salad / "._x").write_bytes(bytes.fromhex("00051607"))
    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert (salad / "todo/x").is_file()
    assert (salad / "todo/._x").is_file()
    assert (salad / "link").is_symlink()
    assert (salad / "fifo").is_fifo()
    assert (salad / "album").is_dir()
    assert all((salad / name).is_file() for name in (log, partial, ".hidden"))


def test_other_disk(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (salad / "x").touch()
    (collection / "y").touch()
    original = Path.stat

    def other_disk(path: Path, *, follow_symlinks: bool = True) -> os.stat_result:
        info = original(path, follow_symlinks=follow_symlinks)
        if path == collection:
            return os.stat_result((*info[:2], info.st_dev + 1, *info[3:10]))
        return info

    monkeypatch.setattr(Path, "stat", other_disk)
    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert (salad / "done/x").is_file()


@pytest.mark.parametrize("where", ["same", "above", "below"])
def test_overlap(salad: Path, where: str) -> None:
    (salad / "x").touch()
    (salad / "sub").mkdir()
    other = {
        "same": salad,
        "above": salad.parent,
        "below": salad / "sub",
    }[where]
    result = run(salad, other)
    assert result.exit_code == 1
    assert (salad / "x").is_file()
    assert not (salad / "todo").exists()


def test_link_to_collection(salad: Path, collection: Path) -> None:
    (salad / "x").touch()
    link = salad.parent / "link"
    link.symlink_to(collection, target_is_directory=True)
    result = run(salad, link)
    assert result.exit_code == 1
    assert f"{link} must be a real directory" in result.output
    assert list(salad.iterdir()) == [salad / "x"]


@pytest.mark.parametrize("name", ["todo", "done"])
def test_output_links(salad: Path, collection: Path, name: str) -> None:
    (salad / "x").touch()
    (salad / name).symlink_to(collection, target_is_directory=True)
    result = run(salad, collection)
    assert result.exit_code == 1
    assert (salad / "x").is_file()
    assert not list(collection.iterdir())


@pytest.mark.parametrize("name", ["todo/z", "todo/._z", "z", "todo"])
def test_preflight(salad: Path, collection: Path, name: str, trashed: Path) -> None:
    (salad / "a").touch()
    (salad / "z").touch()
    problem = salad / name
    (salad / "todo").mkdir()
    if name.startswith("todo/"):
        problem.write_bytes(b"existing")
        result = run(salad, collection)
        assert problem.read_bytes() == b"existing"
        assert "already exists" in result.output
    else:
        set_lock(problem, "uchg")
        try:
            result = run(salad, collection)
        finally:
            set_lock(problem, "nouchg")
        assert "locked" in result.output
    assert result.exit_code == 1
    assert "Nothing was moved" in result.output
    assert not list(trashed.iterdir())
    assert (salad / "a").is_file()
    assert (salad / "z").is_file()
    assert not (salad / "done").exists()


def test_scan_failure(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (salad / "x").touch()
    sub = collection / "sub"
    sub.mkdir()
    original = Path.iterdir

    def fail(path: Path) -> Iterator[Path]:
        if path == sub:
            raise PermissionError("unreadable")
        return original(path)

    monkeypatch.setattr(Path, "iterdir", fail)
    result = run(salad, collection)
    assert result.exit_code == 1
    assert "unreadable" in result.output
    assert list(salad.iterdir()) == [salad / "x"]


def test_directory_listings_can_materialize(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sub = collection / "sub"
    sub.mkdir()
    (sub / "y").touch()
    (salad / "x").touch()
    original = Path.iterdir
    before = policy()

    def list_directory(path: Path) -> Iterator[Path]:
        if path == sub:
            assert policy() == before
        return original(path)

    monkeypatch.setattr(Path, "iterdir", list_directory)
    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert (salad / "done/x").is_file()


def test_location(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(__main__, "ALLOWED_DIRS", ())
    assert run(salad, collection).exit_code == 1
    monkeypatch.setattr(touchid, "COMMAND", ("sh", "-c", "echo confirmed"))
    result = run(salad, collection, "--force")
    assert result.exit_code == 0, result.output


def test_rollback(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (salad / "a").touch()
    (salad / "z").touch()
    original = folders.move_safely

    def fail(source: Path, target: Path) -> None:
        if source.name == "z":
            raise OSError("second move failed")
        original(source, target)

    monkeypatch.setattr(transaction, "move_safely", fail)
    result = run(salad, collection)
    assert result.exit_code == 1
    assert "Everything was moved back" in result.output
    assert sorted(p.name for p in salad.iterdir()) == ["a", "z"]


def test_wrong_type_at_output(salad: Path, collection: Path) -> None:
    (salad / "done").touch()
    result = run(salad, collection)
    assert result.exit_code == 1
    assert (salad / "done").is_file()
    assert not (salad / "todo").exists()


def test_link_to_salad(salad: Path, collection: Path) -> None:
    (salad / "x").touch()
    link = salad.parent / "link"
    link.symlink_to(salad, target_is_directory=True)
    result = run(link, collection)
    assert result.exit_code == 1
    assert (salad / "x").is_file()


def test_companion_locked(salad: Path, collection: Path, trashed: Path) -> None:
    (salad / "x").touch()
    companion = salad / "._x"
    companion.write_bytes(bytes.fromhex("00051607"))
    set_lock(companion, "uchg")
    try:
        result = run(salad, collection)
    finally:
        set_lock(companion, "nouchg")
    assert result.exit_code == 1
    assert "Nothing was moved" in result.output
    assert not list(trashed.iterdir())
    assert sorted(p.name for p in salad.iterdir()) == ["._x", "x"]


def test_difference_after_first_chunk(salad: Path, collection: Path) -> None:
    data = b"x" * (2**21)
    (salad / "x").write_bytes(data + b"a")
    (collection / "x").write_bytes(data + b"b")
    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert (salad / "todo/x").is_file()


def test_forced_mismatch(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (salad / "x").write_bytes(b"abc")
    (collection / "x").write_bytes(b"def")
    offload(monkeypatch, collection / "x")
    result = run(salad, collection, "--compare-bytes")
    assert result.exit_code == 0, result.output
    assert (salad / "todo/x").is_file()
    assert (collection / "x").read_bytes() == b"def"


def test_restore_existing_policy(salad: Path, collection: Path) -> None:
    libc = ctypes.CDLL(None)
    previous = policy()
    assert libc.setiopolicy_np(3, 1, 2) == 0
    try:
        result = run(salad, collection)
        assert result.exit_code == 0, result.output
        assert policy() == 2
    finally:
        assert libc.setiopolicy_np(3, 1, previous) == 0


@pytest.mark.parametrize("operation", ["getiopolicy_np", "setiopolicy_np"])
def test_cannot_disable_downloads(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    (salad / "x").touch()
    (collection / "x").touch()
    libc = ctypes.CDLL(None, use_errno=True)

    def fail(*_args: int) -> int:
        ctypes.set_errno(1)
        return -1

    monkeypatch.setattr(libc, operation, fail)
    monkeypatch.setattr(ctypes, "CDLL", lambda *_args, **_kwargs: libc)
    result = run(salad, collection)
    assert result.exit_code == 1
    assert "Operation not permitted" in result.output
    assert list(salad.iterdir()) == [salad / "x"]
