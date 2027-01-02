"""Run todo on local files, simulating offload with macOS stat flags"""

import ctypes
import os
import stat
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import BinaryIO, Literal

import click
import pytest
from click.testing import CliRunner, Result
from conftest import set_lock

from cindy import __main__, folders, touchid, transaction, trash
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


def tree(root: Path) -> set[str]:
    return {path.relative_to(root).as_posix() for path in root.rglob("*")}


def make_unexpected(path: Path, kind: str) -> None:
    if kind == "hidden directory":
        path.mkdir()
        (path / ".inside").write_bytes(b"abc")
    elif kind == "package":
        (path / "Inner.app").mkdir(parents=True)
        (path / ".inside").write_bytes(b"abc")
    elif kind == "link":
        path.symlink_to(path.parent, target_is_directory=True)
    elif kind == "fifo":
        os.mkfifo(path)
    else:
        path.write_bytes(b"abc")


UNEXPECTED = {
    "hidden file": (".hidden", "hidden"),
    "hidden directory": (".album", "hidden"),
    "link": ("link", "a link"),
    "fifo": ("fifo", "not a file"),
    "pull log": ("cindy-pull 2031-04-02 at 09.05.07.log", "a log of cindy pull"),
    "partial download": (
        "cindy-pull-" + "0" * 32 + ".part",
        "an incomplete download of cindy pull",
    ),
    "package": ("Trip.app", "a package"),
}


@pytest.mark.parametrize("where", ["", "trip"])
@pytest.mark.parametrize("kind", UNEXPECTED)
def test_unexpected_in_salad(
    salad: Path, collection: Path, trashed: Path, kind: str, where: str
) -> None:
    name, reason = UNEXPECTED[kind]
    (salad / "trip").mkdir()
    (salad / "trip/x").write_bytes(b"abc")
    make_unexpected(salad / where / name, kind)
    before = tree(salad)
    result = run(salad, collection)
    assert result.exit_code == 1
    relative = (Path(where) / name).as_posix()
    assert f"Problem with {relative}: {reason}\n" in result.output
    assert result.output.count("Problem with") == 1
    assert "Nothing was moved" in result.output
    assert tree(salad) == before
    assert not list(trashed.iterdir())


@pytest.mark.parametrize("given", ["path", "dot"])
def test_salad_is_a_package(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch, given: str
) -> None:
    package = salad / "Trip.photoslibrary"
    (package / "originals").mkdir(parents=True)
    (package / "originals/x").write_bytes(b"abc")
    before = tree(salad)
    monkeypatch.chdir(package)
    result = run(package if given == "path" else Path(), collection)
    assert result.exit_code == 1
    assert f"{package} is a package. Nothing was moved" in result.output
    assert tree(salad) == before


def test_all_problems_are_listed(salad: Path, collection: Path) -> None:
    (salad / "trip").mkdir()
    (salad / ".hidden").touch()
    (salad / "trip/link").symlink_to(collection)
    result = run(salad, collection)
    assert result.exit_code == 1
    assert "Problem with .hidden: hidden\n" in result.output
    assert "Problem with trip/link: a link\n" in result.output


def test_unexpected_in_collection_and_companions(salad: Path, collection: Path) -> None:
    for kind, (name, _) in UNEXPECTED.items():
        if kind != "package":
            make_unexpected(collection / name, kind)
    # Hidden directories aren't scanned, so packages in them don't matter
    (collection / ".cache/Trip.app").mkdir(parents=True)
    (salad / "trip").mkdir()
    (salad / "trip/x").write_bytes(b"abc")
    (salad / "trip/._x").write_bytes(bytes.fromhex("00051607"))
    (salad / ".DS_Store").touch()
    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert tree(salad) == {
        ".DS_Store",
        "done",
        "todo",
        "todo/trip",
        "todo/trip/x",
        "todo/trip/._x",
    }


def make_trip(salad: Path, collection: Path) -> None:
    """The structure from the spec"""
    (salad / "trip/raw").mkdir(parents=True)
    (salad / "empty").mkdir()
    (salad / "trip/a.jpg").write_bytes(b"aaa")
    (salad / "trip/b.jpg").write_bytes(b"bbb")
    (salad / "trip/raw/c.jpg").write_bytes(b"ccc")
    (salad / "trip/.DS_Store").touch()
    (collection / "a.jpg").write_bytes(b"aaa")


def test_nested(salad: Path, collection: Path, trashed: Path) -> None:
    make_trip(salad, collection)
    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert tree(salad) == {
        "done",
        "done/trip",
        "done/trip/a.jpg",
        "todo",
        "todo/trip",
        "todo/trip/b.jpg",
        "todo/trip/raw",
        "todo/trip/raw/c.jpg",
    }
    assert {path.name for path in trashed.iterdir()} == {"trip", "empty"}
    assert "Done: trip/a.jpg matches a.jpg (same by bytes)" in result.output
    assert "Todo: trip/raw/c.jpg" in result.output
    assert result.output.endswith(
        "Moved 2 emptied directories to the Trash\n"
        "Done: 1 file (1 by bytes)\nTodo: 2 files\n"
    )


def test_nested_dry_run(salad: Path, collection: Path, trashed: Path) -> None:
    make_trip(salad, collection)
    before = tree(salad)
    result = run(salad, collection, "--dry-run")
    assert result.exit_code == 0, result.output
    assert tree(salad) == before
    assert not list(trashed.iterdir())
    assert "Would move trip to the Trash\n" in result.output
    assert "Would move empty to the Trash\n" in result.output
    assert "trip/raw to the Trash" not in result.output
    assert result.output.endswith("Done: 1 file (1 by bytes)\nTodo: 2 files\n")


def test_rerun_adds_to_existing_directories(salad: Path, collection: Path) -> None:
    (collection / "a").write_bytes(b"aaa")
    for directory in ("done/trip", "todo/trip", "trip"):
        (salad / directory).mkdir(parents=True)
    (salad / "done/trip/old").write_bytes(b"old")
    (salad / "todo/trip/old").write_bytes(b"old")
    (salad / "trip/a").write_bytes(b"aaa")
    (salad / "trip/b").write_bytes(b"b")
    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert tree(salad / "done") == {"trip", "trip/old", "trip/a"}
    assert tree(salad / "todo") == {"trip", "trip/old", "trip/b"}


def test_outputs_in_other_case(salad: Path, collection: Path) -> None:
    (salad / "Done").mkdir()
    (salad / "Done/old").write_bytes(b"old")
    if not (salad / "done").exists():
        pytest.skip("The disk tells case apart")
    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert (salad / "Done/old").is_file()


def test_deeper_done_is_ordinary(salad: Path, collection: Path) -> None:
    (salad / "trip/done").mkdir(parents=True)
    (salad / "trip/done/x").write_bytes(b"x")
    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert "Todo: trip/done/x" in result.output
    assert (salad / "todo/trip/done/x").is_file()


def test_locked_subdirectory(salad: Path, collection: Path, trashed: Path) -> None:
    make_trip(salad, collection)
    before = tree(salad)
    set_lock(salad / "trip/raw", "uchg")
    try:
        result = run(salad, collection)
    finally:
        set_lock(salad / "trip/raw", "nouchg")
    assert result.exit_code == 1
    assert "trip/raw is locked or not writable. Nothing was moved" in result.output
    assert tree(salad) == before
    assert not list(trashed.iterdir())


@pytest.mark.parametrize(
    ("name", "reason"),
    [("done/trip", "must be a real directory"), ("todo/trip/b", "already exists")],
)
def test_nested_output_conflict(
    salad: Path, collection: Path, name: str, reason: str
) -> None:
    (salad / "trip").mkdir()
    (salad / "trip/a").write_bytes(b"aaa")
    (salad / "trip/b").write_bytes(b"b")
    (collection / "a").write_bytes(b"aaa")
    (salad / name).parent.mkdir(parents=True)
    if name == "done/trip":
        (salad / name).symlink_to(collection, target_is_directory=True)
    else:
        (salad / name).write_bytes(b"old")
    before = tree(salad)
    result = run(salad, collection)
    assert result.exit_code == 1
    assert reason in result.output
    assert "Nothing was moved" in result.output
    assert tree(salad) == before
    assert tree(collection) == {"a"}


def test_file_appears_during_moves(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch, trashed: Path
) -> None:
    make_trip(salad, collection)
    original = folders.move_safely

    def add(source: Path, target: Path) -> None:
        original(source, target)
        if source.name == "a.jpg":
            (salad / "trip/new.jpg").write_bytes(b"new")

    with monkeypatch.context() as patch:
        patch.setattr(transaction, "move_safely", add)
        result = run(salad, collection)
    assert result.exit_code == 1
    assert "Problem with trip: trip/new.jpg appeared" in result.output
    assert "Files are sorted, but some directories stay, see above" in result.output
    assert "Moved 1 emptied directory to the Trash" in result.output
    assert (salad / "trip/new.jpg").read_bytes() == b"new"
    assert (salad / "done/trip/a.jpg").is_file()
    assert [path.name for path in trashed.iterdir()] == ["empty"]

    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert (salad / "todo/trip/new.jpg").is_file()
    assert not (salad / "trip").exists()


def test_trash_refuses_directory(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch, trashed: Path
) -> None:
    make_trip(salad, collection)
    script = 'case "$1" in */empty) echo refused >&2; exit 1;; esac; mv "$1" "$0"'
    with monkeypatch.context() as patch:
        patch.setattr(trash, "COMMAND", ("sh", "-c", script, str(trashed)))
        result = run(salad, collection)
    assert result.exit_code == 1
    assert "refused" in result.output
    assert result.output.endswith(
        "Done: 1 file (1 by bytes)\nTodo: 2 files\n"
        "Error: Files are sorted, but some directories stay, see above\n"
    )
    assert (salad / "empty").is_dir()
    assert (salad / "done/trip/a.jpg").is_file()
    assert [path.name for path in trashed.iterdir()] == ["trip"]

    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert not (salad / "empty").exists()


def test_nested_rollback(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    make_trip(salad, collection)
    before = tree(salad)
    original = folders.move_safely

    def fail(source: Path, target: Path) -> None:
        if source.name == "b.jpg":
            raise OSError("second move failed")
        original(source, target)

    monkeypatch.setattr(transaction, "move_safely", fail)
    result = run(salad, collection)
    assert result.exit_code == 1
    assert "Everything was moved back" in result.output
    assert tree(salad) == before


def test_no_trash(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (salad / "empty").mkdir()
    monkeypatch.setattr(trash, "COMMAND", (str(salad / "missing"),))
    result = run(salad, collection)
    assert result.exit_code == 1
    assert "Nothing was moved" in result.output
    assert list(salad.iterdir()) == [salad / "empty"]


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


@pytest.mark.parametrize("full", [False, True])
def test_directory_replaced_by_link_during_moves(
    salad: Path,
    collection: Path,
    monkeypatch: pytest.MonkeyPatch,
    trashed: Path,
    *,
    full: bool,
) -> None:
    make_trip(salad, collection)
    elsewhere = salad.parent / "elsewhere"
    elsewhere.mkdir()
    if full:
        (elsewhere / "keep").write_bytes(b"keep")
    original = folders.move_safely

    def replace(source: Path, target: Path) -> None:
        original(source, target)
        if source.name == "a.jpg":
            (salad / "empty").rename(salad.parent / "away")
            (salad / "empty").symlink_to(elsewhere, target_is_directory=True)

    monkeypatch.setattr(transaction, "move_safely", replace)
    result = run(salad, collection)
    assert result.exit_code == 1
    assert "Problem with empty: " in result.output
    assert "Files are sorted, but some directories stay, see above" in result.output
    assert elsewhere.is_dir()
    assert (salad / "empty").is_symlink()
    assert [path.name for path in trashed.iterdir()] == ["trip"]


@pytest.mark.parametrize("options", [[], ["--dry-run"]])
def test_companions_are_not_downloaded(
    salad: Path,
    collection: Path,
    monkeypatch: pytest.MonkeyPatch,
    options: list[str],
) -> None:
    (salad / "trip").mkdir()
    (salad / "trip/x").write_bytes(b"abc")
    (salad / "trip/._x").write_bytes(bytes.fromhex("00051607"))
    before = policy()
    opened: list[int] = []
    original_open = Path.open
    original_iterdir = Path.iterdir

    def record(path: Path, mode: Literal["rb"]) -> BinaryIO:
        if path == salad / "trip/._x":
            opened.append(policy())
        return original_open(path, mode)

    def list_directory(path: Path) -> Iterator[Path]:
        if path == salad / "trip":
            assert policy() == before
        return original_iterdir(path)

    monkeypatch.setattr(Path, "open", record)
    monkeypatch.setattr(Path, "iterdir", list_directory)
    result = run(salad, collection, *options)
    assert result.exit_code == 0, result.output
    # Only the moves read it again, after it was read without downloading
    assert opened[0] == 1
    if options:
        assert set(opened) == {1}


@pytest.mark.parametrize("options", [[], ["--dry-run"]])
def test_packages_in_collection(
    salad: Path, collection: Path, trashed: Path, options: list[str]
) -> None:
    (salad / "trip").mkdir()
    (salad / "trip/x").write_bytes(b"abc")
    package = collection / "year/Trip.app"
    (package / "Inner.app").mkdir(parents=True)
    (package / "x").write_bytes(b"abc")
    before = tree(salad)
    result = run(salad, collection, *options)
    assert result.exit_code == 1
    assert f"Problem with {package}: a package\n" in result.output
    assert result.output.count("Problem with") == 1
    assert "Nothing was moved" in result.output
    assert "matches" not in result.output
    assert tree(salad) == before
    assert not list(trashed.iterdir())


@pytest.mark.parametrize("given", ["path", "dot"])
def test_collection_is_a_package(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch, given: str
) -> None:
    (salad / "x").write_bytes(b"abc")
    package = collection / "Trip.photoslibrary"
    package.mkdir()
    (package / "x").write_bytes(b"abc")
    monkeypatch.chdir(package)
    result = run(salad, package if given == "path" else Path())
    assert result.exit_code == 1
    assert f"{package} is a package. Nothing was moved" in result.output
    assert list(salad.iterdir()) == [salad / "x"]


def test_packages_are_asked_about_once(
    salad: Path, collection: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for root in (salad, collection):
        (root / "a/b").mkdir(parents=True)
    calls: list[list[Path]] = []

    def find(directories: Sequence[Path]) -> set[Path]:
        calls.append(list(directories))
        return set()

    monkeypatch.setattr(__main__, "find_packages", find)
    result = run(salad, collection)
    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    assert {collection, collection / "a", collection / "a/b"} <= set(calls[0])
