import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path

import pytest

from cindy import photos
from cindy.photos import (
    Job,
    Library,
    PhotosError,
    Result,
    download,
    job_input,
    job_key,
    job_line,
    look_up,
    parse_items,
    parse_list,
    parse_result,
    parse_trash,
    read_library,
    trash,
)
from cindy.pull import Item, Resource

SCRIPT = photos.SCRIPT

# Stands in for the script: each command prints the file named after it, its input
# is saved to "input", its arguments to "args", and the files "status" and "error"
# make it fail
FAKE = (
    'echo "$@" > "$0/args"; cat > "$0/input"; cat "$0/$1" 2>/dev/null; '
    'cat "$0/error" >&2 2>/dev/null; exit "$(cat "$0/status" 2>/dev/null || echo 0)"'
)

REFUSED = {"result": "refused"}
DONE = {"id": "A1", "index": 0, "rendered": False, "result": "done"}
LEFT_OUT = {"audio": 0, "undeletable": 0, "older": 0, "newest": None}
SINCE = datetime(2031, 4, 20, 12, 0, 0, 500000, tzinfo=UTC)


def lines(*objects: object) -> str:
    return "".join(f"{json.dumps(obj)}\n" for obj in objects)


def item_dict(**changes: object) -> dict[str, object]:
    base: dict[str, object] = {
        "id": "A1",
        "taken": "2031-05-20T10:00:00.000Z",
        "changed": "2031-05-21T11:00:00.000Z",
        "burst": None,
        "slow_motion": False,
        "resources": [{"index": 0, "kind": 1, "name": "IMG_1234.HEIC", "size": 1000}],
    }
    return base | changes


def job(index: int = 0, name: str = "IMG_1234.HEIC") -> Job:
    return Job("A1", index, name, 1, 1000, "/x/IMG_1234.HEIC", rendered=False)


def rendering() -> Job:
    return Job("A1", 0, "a (edited).MOV", 2, 1000, "/x/a.MOV", rendered=True)


def resource_list(**changes: object) -> str:
    resource = {"index": 0, "kind": 1, "name": "a", "size": 1} | changes
    return lines(item_dict(resources=[resource]), LEFT_OUT)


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
        "rendered": False,
    }
    assert job_input([job(), job(1)]) == f"{job_line(job())}\n{job_line(job(1))}\n"


def test_parse_list() -> None:
    output = lines(
        item_dict(
            resources=[
                {"index": 0, "kind": 1, "name": "IMG_1234.HEIC", "size": 1000},
                {"index": 1, "kind": 99, "name": "x.bin", "size": None},
            ]
        ),
        {
            "audio": 2,
            "undeletable": 3,
            "older": 4,
            "newest": "2031-05-20T10:00:00.000Z",
        },
    )

    assert parse_list(output) == Library(
        (
            Item(
                "A1",
                datetime(2031, 5, 20, 10, tzinfo=UTC),
                datetime(2031, 5, 21, 11, tzinfo=UTC),
                (
                    Resource(0, 1, "IMG_1234.HEIC", 1000),
                    Resource(1, 99, "x.bin", None),
                ),
                None,
                slow_motion=False,
            ),
        ),
        audio=2,
        undeletable=3,
        older=4,
        newest=datetime(2031, 5, 20, 10, tzinfo=UTC),
    )


def test_parse_list_of_a_shot_of_a_burst() -> None:
    output = lines(item_dict(burst="X"), LEFT_OUT)

    assert parse_list(output).items[0].burst == "X"


def test_parse_list_of_a_slow_motion_video() -> None:
    output = lines(item_dict(slow_motion=True), LEFT_OUT)

    assert parse_list(output).items[0].slow_motion is True


def test_parse_list_rejects_an_item_without_burst() -> None:
    old = item_dict()
    del old["burst"]

    with pytest.raises(PhotosError):
        parse_list(lines(old, LEFT_OUT))


def test_parse_list_of_empty_library() -> None:
    assert parse_list(lines(LEFT_OUT)) == Library(
        (), audio=0, undeletable=0, older=0, newest=None
    )


def test_parse_list_accepts_the_base_of_rejected_cases() -> None:
    assert parse_list(resource_list()).items[0].resources == (Resource(0, 1, "a", 1),)


@pytest.mark.parametrize(
    "output",
    [
        "",
        "not JSON\n",
        lines([1, 2]),
        lines(item_dict()),
        lines(LEFT_OUT, LEFT_OUT),
        lines(LEFT_OUT, item_dict()),
        lines({"audio": 0, "undeletable": 0}),
        lines(LEFT_OUT | {"audio": "0"}),
        lines(LEFT_OUT | {"undeletable": None}),
        lines(LEFT_OUT | {"older": None}),
        lines(LEFT_OUT | {"newest": "yesterday"}),
        lines(item_dict(extra=1), LEFT_OUT),
        lines(item_dict(id=1), LEFT_OUT),
        lines(item_dict(taken="yesterday"), LEFT_OUT),
        lines(item_dict(changed="2031-05-21T11:00:00.000"), LEFT_OUT),
        lines(item_dict(resources="none"), LEFT_OUT),
        lines(item_dict(burst=1), LEFT_OUT),
        lines(item_dict(burst=""), LEFT_OUT),
        lines(item_dict(slow_motion=1), LEFT_OUT),
        lines(item_dict(resources=[7]), LEFT_OUT),
        resource_list(index=True),
        resource_list(size="1"),
        resource_list(kind="1"),
        resource_list(name=2),
        resource_list(x=1),
    ],
)
def test_parse_list_rejects_unexpected_lines(output: str) -> None:
    with pytest.raises(PhotosError):
        parse_list(output)


def test_parse_list_refused() -> None:
    with pytest.raises(PhotosError, match="System Settings"):
        parse_list(lines(REFUSED))


def test_parse_items() -> None:
    output = lines(item_dict(), item_dict(id="B2"))

    assert [item.id for item in parse_items(output)] == ["A1", "B2"]
    assert parse_items("") == ()


@pytest.mark.parametrize(
    "output", ["not JSON\n", lines(LEFT_OUT), lines(item_dict(extra=1))]
)
def test_parse_items_rejects_unexpected_lines(output: str) -> None:
    with pytest.raises(PhotosError):
        parse_items(output)


def test_parse_items_refused() -> None:
    with pytest.raises(PhotosError, match="System Settings"):
        parse_items(lines(REFUSED))


def waiting(*jobs: Job) -> dict[tuple[str, int, bool], Job]:
    return {job_key(each): each for each in jobs}


def result_line(**changes: object) -> str:
    return json.dumps(DONE | changes)


def test_parse_result() -> None:
    assert parse_result(result_line(), waiting(job())) == Result(job(), "done", None)
    failed = result_line(result="failed", reason="cut")
    assert parse_result(failed, waiting(job())) == Result(job(), "failed", "cut")
    no_space = result_line(result="no space")
    assert parse_result(no_space, waiting(job())) == Result(job(), "no space", None)


def test_parse_result_tells_a_rendering_from_its_original() -> None:
    jobs = waiting(job(), rendering())

    assert parse_result(result_line(rendered=True), jobs).job == rendering()
    assert parse_result(result_line(), jobs).job == job()


@pytest.mark.parametrize(
    "line",
    [
        result_line(id="B2"),
        result_line(index=1),
        result_line(rendered=True),
        result_line(rendered=0),
        result_line(result="maybe"),
        result_line(result="failed"),
        result_line(reason="x"),
        json.dumps({"id": "A1", "index": 0, "rendered": False}),
        json.dumps({"id": "A1", "index": 0, "result": "done"}),
        result_line(x=1),
        "nope",
    ],
)
def test_parse_result_rejects_unexpected_lines(line: str) -> None:
    with pytest.raises(PhotosError):
        parse_result(line, waiting(job()))


def test_parse_result_refused() -> None:
    with pytest.raises(PhotosError, match="System Settings"):
        parse_result(json.dumps(REFUSED), waiting(job()))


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
    (fake / "list").write_text(lines(item_dict(), LEFT_OUT))

    library = read_library(SINCE)

    assert [item.id for item in library.items] == ["A1"]
    assert (fake / "args").read_text() == f"list {SINCE.timestamp()}\n"


def test_read_library_refused(fake: Path) -> None:
    (fake / "list").write_text(lines(REFUSED))

    with pytest.raises(PhotosError, match="System Settings"):
        read_library(SINCE)


FAILED = "^photos.swift failed with exit status 1$"


def test_read_library_fails(fake: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (fake / "error").write_text("can't find the library\n")
    (fake / "status").write_text("1")

    with pytest.raises(PhotosError, match=FAILED):
        read_library(SINCE)
    # Said once, as the script printed it
    assert capsys.readouterr().err == "can't find the library\n"


def test_look_up(fake: Path) -> None:
    (fake / "lookup").write_text(lines(item_dict()))

    items = look_up(["A1", "B2"])

    assert [item.id for item in items] == ["A1"]
    assert (fake / "args").read_text() == "lookup\n"
    assert (fake / "input").read_text() == "A1\nB2\n"


def test_look_up_fails(fake: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (fake / "error").write_text("an item without a date\n")
    (fake / "status").write_text("1")

    with pytest.raises(PhotosError, match=FAILED):
        look_up(["A1"])
    assert capsys.readouterr().err == "an item without a date\n"


def test_trash(fake: Path) -> None:
    (fake / "trash").write_text(lines({"result": "done"}))

    assert trash(["A1", "B2"]) is True
    assert (fake / "input").read_text() == "A1\nB2\n"


def test_trash_declined(fake: Path) -> None:
    (fake / "trash").write_text(lines({"result": "declined"}))

    assert trash(["A1"]) is False


def test_trash_fails(fake: Path, capsys: pytest.CaptureFixture[str]) -> None:
    (fake / "error").write_text("found only 1 of 2 items\n")
    (fake / "status").write_text("1")

    with pytest.raises(PhotosError, match=FAILED):
        trash(["A1", "B2"])
    assert capsys.readouterr().err == "found only 1 of 2 items\n"


def test_download_yields_results_in_the_order_they_come(fake: Path) -> None:
    failed = DONE | {"index": 1, "result": "failed", "reason": "cut"}
    (fake / "download").write_text(lines(failed, DONE))

    results = list(download([job(0), job(1, "x.MOV")]))

    assert results == [
        Result(job(1, "x.MOV"), "failed", "cut"),
        Result(job(0), "done", None),
    ]
    assert (fake / "input").read_text() == job_input([job(0), job(1, "x.MOV")])


def test_download_stops_after_no_space(fake: Path) -> None:
    no_space = DONE | {"index": 1, "result": "no space"}
    (fake / "download").write_text(lines(DONE, no_space))

    results = list(download([job(0), job(1), job(2)]))

    assert results == [
        Result(job(0), "done", None),
        Result(job(1), "no space", None),
    ]


@pytest.mark.usefixtures("fake")
def test_download_of_nothing() -> None:
    assert list(download([])) == []


def test_download_refused(fake: Path) -> None:
    (fake / "download").write_text(lines(REFUSED))

    with pytest.raises(PhotosError, match="System Settings"):
        list(download([job()]))


def test_download_fails_with_script(
    fake: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (fake / "error").write_text("unknown free space\n")
    (fake / "status").write_text("1")

    with pytest.raises(PhotosError, match=FAILED):
        list(download([job()]))
    assert capsys.readouterr().err == "unknown free space\n"


def test_download_of_many_files_by_a_script_which_exits_at_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # More jobs than a pipe holds, so writing them breaks it
    command = ("sh", "-c", "echo 'gone at once' >&2; exit 1")
    monkeypatch.setattr(photos, "COMMAND", command)

    said: list[str] = []
    with pytest.raises(PhotosError, match=FAILED):
        list(download([job(index) for index in range(5000)], warn=said.append))
    assert said == ["gone at once"]


def test_download_misses_results(fake: Path) -> None:
    (fake / "download").write_text(lines(DONE))

    with pytest.raises(PhotosError, match="stopped after 1 of 2 files"):
        list(download([job(0), job(1)]))


def test_download_gets_a_result_twice(fake: Path) -> None:
    (fake / "download").write_text(lines(DONE, DONE))

    with pytest.raises(PhotosError, match="unexpected line"):
        list(download([job(0), job(1)]))


def test_download_gets_more_results_than_jobs(fake: Path) -> None:
    (fake / "download").write_text(lines(DONE, DONE))

    with pytest.raises(PhotosError, match="unexpected line"):
        list(download([job()]))


def test_download_yields_results_as_they_come(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The second result comes only once the first one has been received
    script = (
        'cat > /dev/null; head -n 1 "$0/download"; '
        'for _ in $(seq 100); do [ -e "$0/go" ] && break; sleep 0.05; done; '
        '[ -e "$0/go" ] || exit 1; tail -n 1 "$0/download"'
    )
    monkeypatch.setattr(photos, "COMMAND", ("sh", "-c", script, str(tmp_path)))
    (tmp_path / "download").write_text(lines(DONE, DONE | {"index": 1}))
    results = download([job(0), job(1)])

    assert next(results).job.index == 0
    (tmp_path / "go").touch()
    assert [result.job.index for result in results] == [1]


def test_download_stops_the_script_when_closed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Like the real script between files: it goes on, until it's stopped
    script = (
        "sleep 10 & trap 'kill $!; touch \"$0/terminated\"; exit' TERM; "
        'cat > /dev/null; cat "$0/download"; wait'
    )
    monkeypatch.setattr(photos, "COMMAND", ("sh", "-c", script, str(tmp_path)))
    (tmp_path / "download").write_text(lines(DONE))
    results = download([job(0), job(1)])

    assert next(results) == Result(job(0), "done", None)
    results.close()

    assert (tmp_path / "terminated").exists()


def test_download_with_a_lot_of_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    # More than a pipe holds, written before any result
    script = (
        "cat > /dev/null; head -c 200000 /dev/zero | tr '\\0' x >&2; "
        "echo ' the end' >&2; exit 1"
    )
    monkeypatch.setattr(photos, "COMMAND", ("sh", "-c", script))

    said: list[str] = []
    with pytest.raises(PhotosError, match=FAILED):
        list(download([job()], warn=said.append))
    assert said == ["x" * 200_000 + " the end"]


def test_swift_script_compiles() -> None:
    subprocess.run(["swiftc", "-typecheck", str(SCRIPT)], check=True)  # noqa: S603, S607


def test_passes_on_warnings_of_each_command(fake: Path) -> None:
    (fake / "list").write_text(lines(LEFT_OUT))
    (fake / "lookup").write_text("")
    (fake / "trash").write_text(lines({"result": "done"}))
    (fake / "download").write_text(lines(DONE))
    (fake / "error").write_text("one\n\ntwo")
    said: list[str] = []

    read_library(SINCE, warn=said.append)
    look_up(["A1"], warn=said.append)
    trash(["A1"], warn=said.append)
    list(download([job()], warn=said.append))

    assert said == ["one", "", "two"] * 4


def test_passes_on_warnings_while_the_script_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Goes on only once the warning has been received
    script = (
        "cat > /dev/null; echo early >&2; "
        'for _ in $(seq 100); do [ -e "$0/go" ] && break; sleep 0.05; done; '
        '[ -e "$0/go" ] || exit 1; cat "$0/download"'
    )
    monkeypatch.setattr(photos, "COMMAND", ("sh", "-c", script, str(tmp_path)))
    (tmp_path / "download").write_text(lines(DONE))

    results = list(download([job()], warn=lambda _: (tmp_path / "go").touch()))

    assert [result.job.index for result in results] == [0]


def test_download_rejects_a_line_after_no_space(fake: Path) -> None:
    no_space = DONE | {"result": "no space"}
    (fake / "download").write_text(lines(no_space, DONE))

    with pytest.raises(PhotosError, match="unexpected line"):
        list(download([job(0), job(1)]))


def test_reads_a_last_line_without_an_end(fake: Path) -> None:
    (fake / "trash").write_text(json.dumps({"result": "done"}))

    assert trash(["A1"]) is True


def test_favorites_stay_in_photos(tmp_path: Path) -> None:
    # Run the selection code with plain data, without importing Photos.
    source = SCRIPT.read_text()
    selection = source[
        source.index("func list(since:") : source.index("/// What the files")
    ]
    script = tmp_path / "list.swift"
    script.write_text(
        """
import Foundation
struct PHAsset {
    let localIdentifier: String
    let isFavorite: Bool
    let burstIdentifier: String?
    let isHidden = false
    static func fetchAssets(withLocalIdentifiers ids: [String],
                            options: Bool) -> [PHAsset] {
        fetchAssets(with: options).filter { ids.contains($0.localIdentifier) }
    }
    static func fetchAssets(withBurstIdentifier id: String,
                            options: Bool) -> [PHAsset] {
        fetchAssets(with: options).filter { $0.burstIdentifier == id }
    }
    static func fetchAssets(with: Bool) -> [PHAsset] {
        [PHAsset(localIdentifier: "video", isFavorite: true, burstIdentifier: nil),
         PHAsset(localIdentifier: "cover", isFavorite: false, burstIdentifier: "b"),
         PHAsset(localIdentifier: "shot", isFavorite: true, burstIdentifier: "b"),
         PHAsset(localIdentifier: "photo", isFavorite: false, burstIdentifier: nil)]
    }
}
func readLines() -> [String] { ["video", "cover", "photo"] }
enum Handling { case pull, audio, undeletable }
func handling(_ asset: PHAsset) -> Handling { .pull }
func fetchOptions() -> Bool { true }
func assets(_ items: [PHAsset]) -> [PHAsset] { items }
func dateTaken(_ asset: PHAsset) -> Date {
    Date(timeIntervalSince1970: asset.localIdentifier == "shot" ? 0 : 100)
}
let dateFormat = Date.ISO8601FormatStyle()
func emitItem(_ asset: PHAsset) { print(asset.localIdentifier) }
func emit(_ summary: [String: Any]) { print(summary["older"] as! Int) }
"""
        + selection
        + "\nlist(since: Date(timeIntervalSince1970: 50))\nlookUp()\n"
    )
    result = subprocess.run(  # noqa: S603
        ["swift", str(script)],  # noqa: S607
        check=True,
        text=True,
        stdout=subprocess.PIPE,
    )
    assert result.stdout.splitlines() == ["photo", "0", "photo"]
