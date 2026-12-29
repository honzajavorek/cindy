import json
import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path

import pytest

from cindy import photos
from cindy.photos import (
    Job,
    PhotosError,
    Result,
    download,
    job_input,
    job_line,
    parse_list,
    parse_result,
    parse_trash,
    read_library,
    trash,
)
from cindy.pull import Item, Resource

SCRIPT = photos.SCRIPT

# Stands in for the script: each command prints the file named after it, its input
# is saved to "input", and the files "status" and "error" make it fail
FAKE = (
    'echo $$ > "$0/pid"; cat > "$0/input"; cat "$0/$1" 2>/dev/null; '
    'cat "$0/error" >&2 2>/dev/null; exit "$(cat "$0/status" 2>/dev/null || echo 0)"'
)

REFUSED = {"result": "refused"}
DONE = {"id": "A1", "index": 0, "result": "done"}


def lines(*objects: object) -> str:
    return "".join(f"{json.dumps(obj)}\n" for obj in objects)


def item_dict(**changes: object) -> dict[str, object]:
    base: dict[str, object] = {
        "id": "A1",
        "taken": "2031-05-20T10:00:00.000Z",
        "changed": "2031-05-21T11:00:00.000Z",
        "resources": [{"index": 0, "kind": 1, "name": "IMG_1234.HEIC", "size": 1000}],
    }
    return base | changes


def job(index: int = 0, name: str = "IMG_1234.HEIC") -> Job:
    return Job("A1", index, name, 1, 1000, "/x/IMG_1234.HEIC")


@pytest.fixture
def fake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    directory = tmp_path / "fake"
    directory.mkdir()
    monkeypatch.setattr(photos, "COMMAND", ("sh", "-c", FAKE, str(directory)))
    return directory


def test_job_line_has_the_keys_the_script_reads() -> None:
    assert json.loads(job_line(job())) == {
        "id": "A1",
        "index": 0,
        "name": "IMG_1234.HEIC",
        "kind": 1,
        "size": 1000,
        "path": "/x/IMG_1234.HEIC",
    }
    assert job_input([job(), job(1)]) == f"{job_line(job())}\n{job_line(job(1))}\n"


def test_parse_list() -> None:
    output = lines(
        {"disk": "/Volumes/Disk"},
        item_dict(
            resources=[
                {"index": 0, "kind": 1, "name": "IMG_1234.HEIC", "size": 1000},
                {"index": 1, "kind": 99, "name": "x.bin", "size": None},
            ]
        ),
    )

    assert parse_list(output) == (
        "/Volumes/Disk",
        (
            Item(
                "A1",
                datetime(2031, 5, 20, 10, tzinfo=UTC),
                datetime(2031, 5, 21, 11, tzinfo=UTC),
                (
                    Resource(0, 1, "IMG_1234.HEIC", 1000),
                    Resource(1, 99, "x.bin", None),
                ),
            ),
        ),
    )


def test_parse_list_of_empty_library() -> None:
    assert parse_list(lines({"disk": "/"})) == ("/", ())


@pytest.mark.parametrize(
    "output",
    [
        "",
        "not JSON\n",
        lines([1, 2]),
        lines({"disk": "/", "extra": 1}),
        lines({"disk": 1}),
        lines({"disk": "/"}, {"disk": "/"}),
        lines({"disk": "/"}, item_dict(extra=1)),
        lines({"disk": "/"}, item_dict(id=1)),
        lines({"disk": "/"}, item_dict(taken="yesterday")),
        lines({"disk": "/"}, item_dict(changed="2031-05-21T11:00:00.000")),
        lines({"disk": "/"}, item_dict(resources="none")),
        lines({"disk": "/"}, item_dict(resources=[7])),
        lines(
            {"disk": "/"},
            item_dict(resources=[{"index": True, "kind": 1, "name": "a", "size": 1}]),
        ),
        lines(
            {"disk": "/"},
            item_dict(resources=[{"index": 0, "kind": 1, "name": "a", "size": "1"}]),
        ),
        lines(
            {"disk": "/"},
            item_dict(
                resources=[{"index": 0, "kind": "1", "name": "a", "size": 1, "x": 1}]
            ),
        ),
        lines(
            {"disk": "/"},
            item_dict(resources=[{"index": 0, "kind": 1, "name": 2, "size": 1}]),
        ),
    ],
)
def test_parse_list_rejects_unexpected_lines(output: str) -> None:
    with pytest.raises(PhotosError):
        parse_list(output)


def test_parse_list_refused() -> None:
    with pytest.raises(PhotosError, match="System Settings"):
        parse_list(lines(REFUSED))


def test_parse_result() -> None:
    assert parse_result(lines(DONE).strip(), job()) == Result("A1", 0, "done", None)
    failed = {"id": "A1", "index": 0, "result": "failed", "reason": "cut"}
    assert parse_result(lines(failed).strip(), job()) == Result(
        "A1", 0, "failed", "cut"
    )
    no_space = {"id": "A1", "index": 0, "result": "no space"}
    assert parse_result(lines(no_space).strip(), job()) == Result(
        "A1", 0, "no space", None
    )


@pytest.mark.parametrize(
    "line",
    [
        json.dumps({"id": "B2", "index": 0, "result": "done"}),
        json.dumps({"id": "A1", "index": 1, "result": "done"}),
        json.dumps({"id": "A1", "index": 0, "result": "maybe"}),
        json.dumps({"id": "A1", "index": 0, "result": "failed"}),
        json.dumps({"id": "A1", "index": 0, "result": "done", "reason": "x"}),
        json.dumps({"id": "A1", "index": 0}),
        json.dumps({"id": "A1", "index": 0, "result": "done", "x": 1}),
        "nope",
    ],
)
def test_parse_result_rejects_unexpected_lines(line: str) -> None:
    with pytest.raises(PhotosError):
        parse_result(line, job())


def test_parse_result_refused() -> None:
    with pytest.raises(PhotosError, match="System Settings"):
        parse_result(json.dumps(REFUSED), job())


def test_parse_trash() -> None:
    assert parse_trash(lines({"result": "done"})) is True
    assert parse_trash(lines({"result": "declined"})) is False


@pytest.mark.parametrize(
    "output",
    [
        "",
        lines({"result": "done"}, {"result": "done"}),
        lines({"result": "later"}),
        lines({"result": "done", "x": 1}),
        "nope\n",
    ],
)
def test_parse_trash_rejects_unexpected_output(output: str) -> None:
    with pytest.raises(PhotosError):
        parse_trash(output)


def test_parse_trash_refused() -> None:
    with pytest.raises(PhotosError, match="System Settings"):
        parse_trash(lines(REFUSED))


def test_read_library(fake: Path) -> None:
    (fake / "list").write_text(lines({"disk": "/"}, item_dict()))

    disk, items = read_library()

    assert disk == "/"
    assert [item.id for item in items] == ["A1"]


def test_read_library_refused(fake: Path) -> None:
    (fake / "list").write_text(lines(REFUSED))

    with pytest.raises(PhotosError, match="System Settings"):
        read_library()


@pytest.mark.parametrize(
    ("error", "message"),
    [("can't find the library\n", "can't find the library"), ("", "exit status 1")],
)
def test_read_library_fails(fake: Path, error: str, message: str) -> None:
    (fake / "error").write_text(error)
    (fake / "status").write_text("1")

    with pytest.raises(PhotosError, match=message):
        read_library()


def test_trash(fake: Path) -> None:
    (fake / "trash").write_text(lines({"result": "done"}))

    assert trash(["A1", "B2"]) is True
    assert (fake / "input").read_text() == "A1\nB2\n"


def test_trash_declined(fake: Path) -> None:
    (fake / "trash").write_text(lines({"result": "declined"}))

    assert trash(["A1"]) is False


def test_trash_fails(fake: Path) -> None:
    (fake / "error").write_text("found only 1 of 2 items\n")
    (fake / "status").write_text("1")

    with pytest.raises(PhotosError, match="found only 1 of 2 items"):
        trash(["A1", "B2"])


def test_download_yields_results_in_order(fake: Path) -> None:
    failed = {"id": "A1", "index": 1, "result": "failed", "reason": "cut"}
    (fake / "download").write_text(lines(DONE, failed))

    results = list(download([job(0), job(1, "x.MOV")]))

    assert results == [
        Result("A1", 0, "done", None),
        Result("A1", 1, "failed", "cut"),
    ]
    assert (fake / "input").read_text() == job_input([job(0), job(1, "x.MOV")])


def test_download_stops_after_no_space(fake: Path) -> None:
    no_space = {"id": "A1", "index": 1, "result": "no space"}
    (fake / "download").write_text(lines(DONE, no_space))

    results = list(download([job(0), job(1), job(2)]))

    assert results == [
        Result("A1", 0, "done", None),
        Result("A1", 1, "no space", None),
    ]


@pytest.mark.usefixtures("fake")
def test_download_of_nothing() -> None:
    assert list(download([])) == []


def test_download_refused(fake: Path) -> None:
    (fake / "download").write_text(lines(REFUSED))

    with pytest.raises(PhotosError, match="System Settings"):
        list(download([job()]))


def test_download_fails_with_script(fake: Path) -> None:
    (fake / "error").write_text("unknown free space\n")
    (fake / "status").write_text("1")

    with pytest.raises(PhotosError, match="unknown free space"):
        list(download([job()]))


def test_download_misses_results(fake: Path) -> None:
    (fake / "download").write_text(lines(DONE))

    with pytest.raises(PhotosError, match="stopped after 1 of 2 files"):
        list(download([job(0), job(1)]))


def test_download_gets_more_results_than_jobs(fake: Path) -> None:
    (fake / "download").write_text(lines(DONE, DONE))

    with pytest.raises(PhotosError, match="unexpected line"):
        list(download([job()]))


def test_download_stops_the_script_when_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    directory = tmp_path / "fake"
    directory.mkdir()
    # Like the real script between files: it goes on, until it's stopped
    script = 'echo $$ > "$0/pid"; cat > "$0/input"; cat "$0/$1"; exec sleep 60'
    monkeypatch.setattr(photos, "COMMAND", ("sh", "-c", script, str(directory)))
    (directory / "download").write_text(lines(DONE))
    results = download([job(0), job(1)])

    assert next(results) == Result("A1", 0, "done", None)
    results.close()

    pid = int((directory / "pid").read_text())
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)


def test_swift_script_compiles() -> None:
    subprocess.run(["swiftc", "-typecheck", str(SCRIPT)], check=True)  # noqa: S603, S607
