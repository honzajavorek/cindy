"""Runs whole pulls on temporary directories, with made-up Apple Photos and Trash"""

import json
import os
import stat
import sys
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import click
import pytest
from click.testing import CliRunner, Result

from cindy import journal, photos, trash
from cindy.__main__ import main
from cindy.pull import is_log_name

NOW = datetime.now(UTC).replace(microsecond=0)

# Stands in for photos.swift. What it does is described by library.json next to it
FAKE = r"""
import json, os, signal, stat, sys, time
from datetime import datetime
from pathlib import Path

root = Path(sys.argv[1])
command = sys.argv[2]
state = json.loads((root / "library.json").read_text())

def emit(obj):
    print(json.dumps(obj), flush=True)

def log(name, value):
    with (root / name).open("a") as file:
        file.write(json.dumps(value) + "\n")

def is_recent(item, since):
    return datetime.fromisoformat(item["taken"]).timestamp() >= since

if command == "list":
    since = float(sys.argv[3])
    log("lists", since)
    items = state["items"]
    bursts = {item["burst"] for item in items if is_recent(item, since)} - {None}
    older = 0
    for item in items:
        if is_recent(item, since) or item["burst"] in bursts:
            emit(item)
        else:
            older += 1
    dates = [datetime.fromisoformat(item["taken"]) for item in items]
    newest = max(dates).isoformat() if dates else None
    emit(state["left_out"] | {"older": older, "newest": newest})
elif command == "lookup":
    ids = sys.stdin.read().splitlines()
    log("lookups", ids)
    if state["lookup_fails"]:
        sys.exit("can't look up")
    for path in state["delete"]:
        os.remove(path)
    for path, content in state["overwrite"].items():
        Path(path).write_text(content)
    items = state["items_later"]
    bursts = {item["burst"] for item in items if item["id"] in ids} - {None}
    for item in items:
        if item["id"] in ids or item["burst"] in bursts:
            emit(item)
elif command == "download":
    lines = sys.stdin.read().splitlines()
    # As when later files finish first
    for line in reversed(lines) if state["reverse"] else lines:
        job = json.loads(line)
        log("jobs", job)
        sys.stderr.write(state["warnings"].get(command, ""))
        sys.stderr.flush()
        key = f"{job['id']}/{'rendered' if job['rendered'] else job['index']}"
        action = state["actions"].get(key, "done")
        content = state["files"][key].encode()
        with open(job["path"], "xb") as file:
            file.write(content if action == "done" else content[:1])
        if state["hide"]:
            os.chflags(job["path"], stat.UF_HIDDEN)
        answer = {key: job[key] for key in ("id", "index", "rendered")}
        answer["result"] = action
        if action == "interrupt":
            # Once the earlier files have their names
            while len(list(Path(job["path"]).parent.glob("cindy-pull-*"))) > 1:
                time.sleep(0.01)
            os.kill(os.getppid(), signal.SIGINT)
            time.sleep(10)
            sys.exit(1)
        if action == "crash":
            sys.exit("the script crashed")
        if action == "vanish":
            os.remove(job["path"])
            answer["result"] = "done"
        if action == "short":
            answer["result"] = "done"
        if action == "failed":
            answer["reason"] = "the network is down"
        emit(answer)
        if action == "no space":
            break
elif command == "trash":
    sys.stderr.write(state["warnings"].get(command, ""))
    log("trashed_ids", sys.stdin.read().splitlines())
    if state["trash"] == "crash":
        sys.exit("can't trash")
    emit({"result": state["trash"]})
"""


class Library:
    """The made-up Apple Photos, and what happens in it"""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.items: list[dict[str, object]] = []
        self.items_later: list[dict[str, object]] | None = None
        self.files: dict[str, str] = {}
        self.actions: dict[str, str] = {}
        self.delete: list[str] = []
        self.overwrite: dict[str, str] = {}
        self.left_out = {"audio": 0, "undeletable": 0}
        self.trash = "done"
        self.lookup_fails = False
        self.reverse = False
        self.hide = False
        self.warnings: dict[str, str] = {}

    def add(
        self,
        item_id: str,
        *files: tuple[str, str],
        days_old: float = 1,
        kinds: tuple[int, ...] = (1, 9),
        burst: str | None = None,
        slow_motion: bool = False,
    ) -> None:
        resources = []
        for index, (name, content) in enumerate(files):
            self.files[f"{item_id}/{index}"] = content
            resources.append(
                {
                    "index": index,
                    "kind": kinds[index],
                    "name": name,
                    "size": len(content.encode()),
                }
            )
        taken = (NOW - timedelta(days=days_old)).isoformat()
        self.items.append(
            {
                "id": item_id,
                "taken": taken,
                "changed": taken,
                "burst": burst,
                "slow_motion": slow_motion,
                "resources": resources,
            }
        )

    def run(self, *args: str | Path) -> Result:
        later = self.items if self.items_later is None else self.items_later
        state = vars(self) | {"items_later": later, "root": None}
        (self.root / "library.json").write_text(json.dumps(state))
        return CliRunner().invoke(main, ["pull", *map(str, args)])

    def log(self, name: str) -> list[object]:
        path = self.root / name
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text().splitlines()]


@pytest.fixture
def library(
    tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch
) -> Library:
    root = tmp_path_factory.mktemp("library")
    (root / "fake.py").write_text(FAKE)
    command = (sys.executable, str(root / "fake.py"), str(root))
    monkeypatch.setattr(photos, "COMMAND", command)
    return Library(root)


@pytest.fixture
def target(tmp_path: Path) -> Path:
    path = tmp_path.resolve() / "unsorted"
    path.mkdir()
    return path


def read(directory: Path) -> dict[str, str]:
    return {
        path.name: path.read_text()
        for path in directory.iterdir()
        if not is_log_name(path.name)
    }


def read_logs(directory: Path) -> list[str]:
    return [
        path.read_text()
        for path in sorted(directory.iterdir())
        if is_log_name(path.name)
    ]


def test_pulls_and_trashes(library: Library, target: Path) -> None:
    library.add("B", ("IMG_2.HEIC", "two"), ("IMG_2.MOV", "live"), days_old=2)
    library.add("A", ("IMG_1.HEIC", "one"), days_old=3)

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert read(target) == {
        "IMG_1.HEIC": "one",
        "IMG_2.HEIC": "two",
        "IMG_2.MOV": "live",
    }
    assert library.log("trashed_ids") == [["A", "B"]]
    assert "Moving 2 items to Recently Deleted" in result.output
    assert "Moved 2 items to Recently Deleted" in result.output


def test_sets_dates_to_when_taken(library: Library, target: Path) -> None:
    # In the future, as with a wrong clock of a camera, because an earlier date of
    # modification moves the one of creation back on APFS, without it being set
    library.add("A", ("IMG_1.HEIC", "one"), days_old=-3)

    result = library.run(target)

    assert result.exit_code == 0, result.output
    info = (target / "IMG_1.HEIC").stat()
    taken = (NOW + timedelta(days=3)).timestamp()
    assert (info.st_birthtime, info.st_mtime) == (taken, taken)


def test_reports_older_and_left_out_ones(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), days_old=40)
    library.add("B", ("IMG_2.HEIC", "two"), days_old=50)
    library.add("C", ("IMG_3.HEIC", "three"), days_old=60)
    library.left_out = {"audio": 2, "undeletable": 3}

    result = library.run(target)

    assert result.exit_code == 0, result.output
    newest = (NOW - timedelta(days=40)).astimezone()
    assert f"The newest item was taken on {newest:%Y-%m-%d %H:%M}" in result.output
    assert "Leaving 3 older items alone" in result.output
    assert "Leaving out 2 audio items" in result.output
    assert "Leaving out 3 items which can't be deleted" in result.output
    assert read(target) == {}
    assert library.log("trashed_ids") == []


def test_says_nothing_about_an_empty_library(library: Library, target: Path) -> None:
    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert "newest" not in result.output
    assert "Leaving" not in result.output


def test_looks_up_only_the_downloaded_items(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), days_old=2)
    library.add("B", ("IMG_2.HEIC", "two"))
    library.add("C", ("IMG_3.HEIC", "three"), days_old=40)
    library.actions["B/0"] = "failed"

    before = datetime.now(UTC) - timedelta(days=30)
    result = library.run(target)
    after = datetime.now(UTC) - timedelta(days=30)

    assert result.exit_code == 1
    [since] = library.log("lists")
    assert isinstance(since, float)
    assert before.timestamp() <= since <= after.timestamp()
    assert library.log("lookups") == [["A"]]
    assert library.log("trashed_ids") == [["A"]]


def test_since_days_ago(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), days_old=40)

    result = library.run(target, "--since-days-ago=41")

    assert result.exit_code == 0, result.output
    assert read(target) == {"IMG_1.HEIC": "one"}


@pytest.mark.parametrize("days", ["0", "-1", "1.5", "x"])
def test_rejects_wrong_number_of_days(
    library: Library, target: Path, days: str
) -> None:
    result = library.run(target, f"--since-days-ago={days}")

    assert result.exit_code == 2
    assert library.log("lists") == []


def test_rejects_missing_and_unwritable_directory(
    library: Library, target: Path
) -> None:
    missing = library.run(target / "missing")
    target.chmod(0o500)
    try:
        unwritable = library.run(target)
    finally:
        target.chmod(0o700)

    assert (missing.exit_code, unwritable.exit_code) == (2, 2)
    assert library.log("lists") == []


def test_dry_run_changes_nothing(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "x" * 1_000_000), days_old=3)
    library.add("B", ("IMG_2.HEIC", "x" * 500_000), days_old=1)
    leftover = target / f"cindy-pull-{'0' * 32}.part"
    leftover.write_text("half")

    result = library.run(target, "--dry-run")

    assert result.exit_code == 0, result.output
    first = (NOW - timedelta(days=3)).astimezone()
    last = (NOW - timedelta(days=1)).astimezone()
    assert (
        f"Would pull 2 items, 1.5 MB, taken from {first:%Y-%m-%d} "
        f"to {last:%Y-%m-%d}" in result.output
    )
    assert read(target) == {leftover.name: "half"}
    assert library.log("jobs") == []
    assert library.log("lookups") == []


def test_dry_run_of_nothing_with_a_problem(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), kinds=(19,))

    result = library.run(target, "--dry-run")

    assert result.exit_code == 1
    assert "Would pull 0 items\n" in result.output
    assert "Problem with A from " in result.output


def test_an_item_with_a_problem_stays(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), ("x.bin", "?"), kinds=(1, 19))
    library.add("B", ("IMG_2.HEIC", "two"))

    result = library.run(target)

    assert result.exit_code == 1
    assert "unknown kind of file 19" in result.output
    assert read(target) == {"IMG_2.HEIC": "two"}
    assert library.log("trashed_ids") == [["B"]]


@pytest.mark.parametrize(
    ("action", "reason"),
    [
        ("failed", "the network is down"),
        ("short", "got 1 of 4 bytes"),
        ("vanish", "No such file"),
    ],
)
def test_goes_on_after_a_failed_file(
    library: Library, target: Path, trashed: Path, action: str, reason: str
) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), ("IMG_1.MOV", "live"), days_old=2)
    library.add("B", ("IMG_2.HEIC", "two"))
    library.actions["A/1"] = action

    result = library.run(target)

    assert result.exit_code == 1
    assert "Problem with IMG_1.HEIC from " in result.output
    assert reason in result.output
    assert read(target) == {"IMG_1.HEIC": "one", "IMG_2.HEIC": "two"}
    assert library.log("trashed_ids") == [["B"]]
    # Vanished ones are gone, others are in the Trash
    assert len(list(trashed.iterdir())) == (action != "vanish")


def test_stops_after_no_space_and_offers_to_trash(
    library: Library, target: Path, trashed: Path
) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), days_old=3)
    library.add("B", ("IMG_2.HEIC", "two"), ("IMG_2.MOV", "live"), days_old=2)
    library.add("C", ("IMG_3.HEIC", "three"))
    library.actions["B/1"] = "no space"

    result = library.run(target)

    assert result.exit_code == 1
    assert "Not enough free space" in result.output
    assert read(target) == {"IMG_1.HEIC": "one", "IMG_2.HEIC": "two"}
    assert read(trashed).popitem()[1] == "l"
    assert library.log("trashed_ids") == [["A"]]
    assert "Moving 1 item to Recently Deleted" in result.output


def test_interrupted(library: Library, target: Path, trashed: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), days_old=3)
    library.add("B", ("IMG_2.HEIC", "two"))
    library.actions["B/0"] = "interrupt"

    result = library.run(target)

    assert result.exit_code == 1
    assert "Aborted" in result.output
    assert read(target) == {"IMG_1.HEIC": "one"}
    assert list(read(trashed).values()) == ["t"]
    assert library.log("trashed_ids") == []


def test_script_crashes(library: Library, target: Path, trashed: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), days_old=3)
    library.add("B", ("IMG_2.HEIC", "two"))
    library.actions["B/0"] = "crash"

    result = library.run(target)

    assert result.exit_code == 1
    assert result.output.count("the script crashed") == 1
    assert "Nothing was trashed: photos.swift failed with exit status 1" in (
        result.output
    )
    assert read(target) == {"IMG_1.HEIC": "one"}
    assert list(read(trashed).values()) == ["t"]
    assert library.log("trashed_ids") == []


def test_trashes_leftovers_of_a_crash(
    library: Library, target: Path, trashed: Path
) -> None:
    leftover = target / f"cindy-pull-{'0' * 32}.part"
    leftover.write_text("half")
    (target / "cindy-pull-mine.part").write_text("mine")
    (target / f"cindy-pull-{'1' * 32}.part").mkdir()
    (target / f"cindy-pull-{'2' * 32}.part").symlink_to("cindy-pull-mine.part")

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert read(trashed) == {leftover.name: "half"}
    # And the log
    assert len(list(target.iterdir())) == 4


def test_trashes_leftovers_under_the_old_hidden_name(
    library: Library, target: Path, trashed: Path
) -> None:
    leftover = target / f".cindy-pull-{'0' * 32}.part"
    leftover.write_text("half")

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert read(trashed) == {leftover.name: "half"}


def test_stops_if_leftovers_cannot_be_trashed(
    library: Library, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    (target / f"cindy-pull-{'0' * 32}.part").write_text("half")
    monkeypatch.setattr(trash, "COMMAND", ("false",))

    result = library.run(target)

    assert result.exit_code == 1
    assert "Could not move" in result.output
    assert library.log("jobs") == []


def test_reports_an_incomplete_file_which_cannot_be_trashed(
    library: Library, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    library.actions["A/0"] = "failed"
    monkeypatch.setattr(trash, "COMMAND", ("false",))

    result = library.run(target)

    assert result.exit_code == 1
    assert "the network is down" in result.output
    assert "Could not move" in result.output


def test_needs_the_trash(
    library: Library, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(trash, "COMMAND", ("/nowhere/trash",))

    result = library.run(target)

    assert result.exit_code == 1
    assert library.log("lists") == []


def test_cannot_read_the_library(target: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    command = ("sh", "-c", """echo '{"result": "refused"}'""")
    monkeypatch.setattr(photos, "COMMAND", command)

    result = CliRunner().invoke(main, ["pull", str(target)])

    assert result.exit_code == 1
    assert "System Settings" in result.output


def test_repeated_runs_add_no_copies(
    library: Library, target: Path, trashed: Path
) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), days_old=2)
    library.add("B", ("IMG_2.HEIC", "two"))
    # Identical under a numbered name, with a gap before it
    (target / "IMG_1.HEIC").write_text("other")
    (target / "IMG_1 (5).HEIC").write_text("one")
    (target / "img_2.heic").write_text("two")
    os.utime(target / "img_2.heic", (1_000_000, 1_000_000))

    result = library.run(target, "--compare-bytes")

    assert result.exit_code == 0, result.output
    assert read(target) == {
        "IMG_1.HEIC": "other",
        "IMG_1 (5).HEIC": "one",
        "img_2.heic": "two",
    }
    assert (target / "img_2.heic").stat().st_mtime == 1_000_000
    assert sorted(read(trashed).values()) == ["one", "two"]
    assert library.log("trashed_ids") == [["A", "B"]]
    assert "Downloaded 0 files, 0.0 MB, 2 already there" in result.output
    assert "Already there: IMG_1 (5).HEIC" in read_logs(target)[0]


def test_two_photos_of_the_same_name(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), days_old=3)
    library.add("B", ("IMG_1.HEIC", "two"), days_old=2)

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert read(target) == {"IMG_1.HEIC": "one", "IMG_1 (2).HEIC": "two"}
    assert library.log("trashed_ids") == [["A", "B"]]


def test_does_not_use_a_link_as_the_file(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    elsewhere = target.parent / "elsewhere"
    elsewhere.write_text("one")
    (target / "IMG_1.HEIC").symlink_to(elsewhere)

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert not (target / "IMG_1 (2).HEIC").is_symlink()
    assert (target / "IMG_1 (2).HEIC").read_text() == "one"


def test_declined_in_macos(
    library: Library, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    library.trash = "declined"
    trash_items = photos.trash

    def show_dialog(ids: Iterable[str], *, warn: photos.Warn) -> bool:
        click.echo("<dialog of macOS>")
        return trash_items(ids, warn=warn)

    monkeypatch.setattr(photos, "trash", show_dialog)

    result = library.run(target)

    assert result.exit_code == 1
    before, _ = result.output.split("<dialog of macOS>")
    assert "Moving 1 item to Recently Deleted" in before
    assert "Nothing was trashed, you declined it in macOS" in result.output
    assert "Moved" not in result.output
    assert read(target) == {"IMG_1.HEIC": "one"}


def test_trashing_fails(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    library.trash = "crash"

    result = library.run(target)

    assert result.exit_code == 1
    assert result.output.count("can't trash") == 1
    assert "Nothing was trashed: photos.swift failed" in result.output


def test_cannot_look_the_items_up(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    library.lookup_fails = True

    result = library.run(target)

    assert result.exit_code == 1
    assert result.output.count("can't look up") == 1
    assert "Nothing was trashed: photos.swift failed" in result.output
    assert library.log("trashed_ids") == []


def test_an_item_changed_meanwhile(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), days_old=2)
    library.add("B", ("IMG_2.HEIC", "two"))
    library.items_later = [
        library.items[0] | {"changed": NOW.isoformat()},
        library.items[1],
    ]

    result = library.run(target)

    assert result.exit_code == 1
    assert "changed or gone in Apple Photos" in result.output
    assert library.log("trashed_ids") == [["B"]]
    assert "Moving 1 item to Recently Deleted" in result.output


def test_an_item_gone_meanwhile(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), days_old=2)
    library.add("B", ("IMG_2.HEIC", "two"))
    library.items_later = library.items[1:]

    result = library.run(target)

    assert result.exit_code == 1
    assert "Problem with IMG_1.HEIC from " in result.output
    assert "changed or gone in Apple Photos" in result.output
    assert library.log("trashed_ids") == [["B"]]


@pytest.mark.parametrize("change", ["delete", "overwrite"])
def test_a_file_changed_before_trashing(
    library: Library, target: Path, change: str
) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), ("IMG_1.MOV", "live"))
    if change == "delete":
        library.delete = [str(target / "IMG_1.MOV")]
    else:
        library.overwrite = {str(target / "IMG_1.MOV"): "longer than before"}

    result = library.run(target)

    assert result.exit_code == 1
    assert "IMG_1.MOV is missing or has a wrong size" in result.output
    assert library.log("trashed_ids") == []
    assert "to Recently Deleted" not in result.output


def add_burst(library: Library) -> None:
    library.add("A", ("IMG_1.JPG", "one"), days_old=31, burst="X")
    library.add("B", ("IMG_2.JPG", "two"), days_old=29, burst="X")
    library.add("C", ("IMG_3.JPG", "three"), days_old=2)


def test_pulls_and_trashes_a_whole_burst(library: Library, target: Path) -> None:
    add_burst(library)

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert read(target) == {
        "IMG_1 (burst).JPG": "one",
        "IMG_2 (burst).JPG": "two",
        "IMG_3.JPG": "three",
    }
    assert library.log("trashed_ids") == [["A", "B", "C"]]


@pytest.mark.parametrize("trouble", ["failed", "new shot", "changed", "file gone"])
def test_keeps_a_whole_burst(library: Library, target: Path, trouble: str) -> None:
    add_burst(library)
    if trouble == "failed":
        library.actions["B/0"] = "failed"
    elif trouble == "new shot":
        earlier = list(library.items)
        library.add("D", ("IMG_4.JPG", "four"), burst="X")
        library.items, library.items_later = earlier, library.items
    elif trouble == "changed":
        library.items_later = [
            library.items[0],
            library.items[1] | {"changed": NOW.isoformat()},
            library.items[2],
        ]
    else:
        library.delete = [str(target / "IMG_2 (burst).JPG")]

    result = library.run(target)

    assert result.exit_code == 1
    assert library.log("trashed_ids") == [["C"]]
    # As it happens, and in the summary
    assert result.output.count("Problem with the burst of IMG_") == 2
    assert "kept whole in Apple Photos" in result.output


def add_slow_motion_of(
    library: Library, item_id: str, name: str, rendering: str = "slowed"
) -> None:
    library.add(
        item_id,
        (name, "fast"),
        ("Adjustments.plist", "recipe"),
        kinds=(2, 7),
        slow_motion=True,
    )
    library.files[f"{item_id}/rendered"] = rendering


def add_slow_motion(library: Library, rendering: str = "slowed") -> None:
    add_slow_motion_of(library, "A", "IMG_1.MOV", rendering)


def test_pulls_slow_motion_with_its_rendering(library: Library, target: Path) -> None:
    add_slow_motion(library)

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert read(target) == {"IMG_1.MOV": "fast", "IMG_1 (edited).MOV": "slowed"}
    taken = (NOW - timedelta(days=1)).timestamp()
    assert (target / "IMG_1 (edited).MOV").stat().st_mtime == taken
    assert library.log("trashed_ids") == [["A"]]


@pytest.mark.parametrize(
    ("action", "rendering", "reason"),
    [
        ("failed", "slowed", "the network is down"),
        ("done", "", "the export is empty"),
    ],
)
def test_keeps_slow_motion_without_its_rendering(
    library: Library, target: Path, action: str, rendering: str, reason: str
) -> None:
    add_slow_motion(library, rendering)
    library.actions["A/rendered"] = action

    result = library.run(target)

    assert result.exit_code == 1
    assert reason in result.output
    assert read(target) == {"IMG_1.MOV": "fast"}
    assert library.log("trashed_ids") == []


def test_keeps_slow_motion_with_a_changed_rendering(
    library: Library, target: Path
) -> None:
    add_slow_motion(library)
    library.overwrite = {str(target / "IMG_1 (edited).MOV"): "cut"}

    result = library.run(target)

    assert result.exit_code == 1
    assert "IMG_1 (edited).MOV is missing or has a wrong size" in result.output
    assert library.log("trashed_ids") == []


def test_repeated_runs_add_no_copies_of_a_rendering(
    library: Library, target: Path, trashed: Path
) -> None:
    add_slow_motion(library)
    library.trash = "declined"
    library.run(target)
    # The next export isn't identical
    library.files["A/rendered"] = "slowed again"
    library.trash = "done"

    result = library.run(target, "--compare-bytes")

    assert result.exit_code == 0, result.output
    assert read(target) == {"IMG_1.MOV": "fast", "IMG_1 (edited).MOV": "slowed"}
    assert "Already there: IMG_1 (edited).MOV" in "".join(read_logs(target))
    assert "slowed again" in read(trashed).values()
    assert library.log("trashed_ids") == [["A"], ["A"]]


@pytest.mark.parametrize("content", ["other", ""])
def test_does_not_take_another_file_for_the_rendering(
    library: Library, target: Path, content: str
) -> None:
    add_slow_motion(library)
    # Another date, unless it's empty
    other = target / "IMG_1 (edited).MOV"
    other.write_text(content)
    if not content:
        taken = (NOW - timedelta(days=1)).timestamp()
        os.utime(other, (taken, taken))

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert (target / "IMG_1 (edited) (2).MOV").read_text() == "slowed"
    assert other.read_text() == content


def test_logs_files_instead_of_listing_them(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), ("IMG_1.MOV", "live"), days_old=2)
    library.add("B", ("IMG_2.HEIC", "two"))

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert "IMG_" not in result.output
    assert "Downloaded 3 files, 0.0 MB\n" in result.output
    [log] = read_logs(target)
    for name in ("IMG_1.HEIC", "IMG_1.MOV", "IMG_2.HEIC"):
        assert f"Downloaded {name}" in log
    # Also what the terminal shows
    assert "Reading Apple Photos" in log
    assert "Moved 2 items to Recently Deleted" in log
    [path] = [path for path in target.iterdir() if is_log_name(path.name)]
    assert f"Details are in {path}" in result.output
    # Not a terminal, so no progress bar
    assert "\r" not in result.output


def test_each_run_has_its_own_log(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    library.trash = "declined"

    library.run(target)
    library.run(target)

    first, second = read_logs(target)
    assert "Downloaded IMG_1.HEIC" in first + second
    assert "Already there: IMG_1.HEIC" in first + second


def test_shows_a_progress_bar_in_a_terminal(
    library: Library, target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    library.add("A", ("IMG_1.HEIC", "x" * 1_000_000), days_old=2)
    library.add("B", ("IMG_2.HEIC", "x" * 3_000_000))
    library.actions["B/0"] = "failed"
    monkeypatch.setattr(journal, "is_terminal", lambda: True)
    monkeypatch.setenv("COLUMNS", "200")

    result = library.run(target)

    assert result.exit_code == 1
    assert "  0%, 0.0 MB of 4.0 MB, 0/2 files, 0/2 items" in result.stderr
    assert "1.0 MB of 4.0 MB, 1/2 files, 1/2 items" in result.stderr
    assert "100%, 4.0 MB of 4.0 MB, 2/2 files, 2/2 items" in result.stderr
    # The problem has a line of its own, the bar is wiped before it
    assert "\rProblem with IMG_2.HEIC from " in result.stderr


def test_shows_problems_as_they_happen(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), days_old=2)
    library.add("B", ("IMG_2.HEIC", "two"))
    library.actions["A/0"] = "failed"

    result = library.run(target)

    before, after = result.output.split("Moving 1 item")
    assert "Problem with IMG_1.HEIC from " in before
    assert "Problem with IMG_1.HEIC from " in after
    assert "the network is down" in read_logs(target)[0]
    assert "There were problems, see above" in read_logs(target)[0]


def test_shows_what_the_script_warns_about(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    library.warnings = {"download": "  careful: a thing\n", "trash": "unfinished"}

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert "  careful: a thing\n" in result.stderr
    assert "unfinished\n" in result.stderr
    [log] = read_logs(target)
    assert "careful: a thing" in log
    assert "unfinished" in log


@pytest.mark.parametrize(
    ("action", "logged"), [("interrupt", "KeyboardInterrupt"), ("crash", "crashed")]
)
def test_logs_why_it_stopped(
    library: Library, target: Path, action: str, logged: str
) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    library.actions["A/0"] = action

    result = library.run(target)

    assert result.exit_code == 1
    assert logged in read_logs(target)[0]


def test_logs_an_error_of_reading(
    target: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    command = ("sh", "-c", """echo '{"result": "refused"}'""")
    monkeypatch.setattr(photos, "COMMAND", command)

    CliRunner().invoke(main, ["pull", str(target)])

    assert "System Settings" in read_logs(target)[0]


def job_id(job: object) -> object:
    assert isinstance(job, dict)
    return job["id"]


def pull_without_trashing(library: Library, target: Path) -> int:
    """Run a pull whose trashing is declined, and return how many files it asked for"""
    library.trash = "declined"
    library.run(target)
    library.trash = "done"
    return len(library.log("jobs"))


def test_does_not_download_what_is_there(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), ("IMG_1.MOV", "live"), days_old=2)
    add_slow_motion_of(library, "B", "IMG_2.MOV")
    jobs = pull_without_trashing(library, target)
    library.add("C", ("IMG_3.HEIC", "three"))

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert [job_id(job) for job in library.log("jobs")[jobs:]] == ["C"]
    assert "4 files are already there, not downloading them" in result.output
    assert "Downloading 1 file, " in result.output
    assert "Downloaded 1 file, " in result.output
    assert "IMG_" not in result.output
    assert "Already there: IMG_1.MOV, not downloaded" in "".join(read_logs(target))
    assert library.log("trashed_ids")[-1] == ["A", "B", "C"]
    assert len(read(target)) == 5


def test_downloads_nothing_if_all_is_there(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    jobs = pull_without_trashing(library, target)

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert len(library.log("jobs")) == jobs
    assert "1 file is already there, not downloading it" in result.output
    assert "Downloading" not in result.output
    assert library.log("trashed_ids")[-1] == ["A"]


def test_compare_bytes_downloads_again(
    library: Library, target: Path, trashed: Path
) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    jobs = pull_without_trashing(library, target)

    result = library.run(target, "--compare-bytes")

    assert result.exit_code == 0, result.output
    assert len(library.log("jobs")) == jobs + 1
    assert "not downloading" not in result.output
    assert "Downloaded 0 files, 0.0 MB, 1 already there" in result.output
    assert read(target) == {"IMG_1.HEIC": "one"}
    assert list(read(trashed).values()) == ["one"]


def test_one_file_cannot_stand_for_two_items(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), days_old=2)
    library.add("B", ("IMG_1.HEIC", "two"), days_old=2)
    # Only B's file is there
    (target / "IMG_1.HEIC").write_text("two")
    taken = (NOW - timedelta(days=2)).timestamp()
    os.utime(target / "IMG_1.HEIC", (taken, taken))

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert read(target) == {"IMG_1.HEIC": "two", "IMG_1 (2).HEIC": "one"}
    assert library.log("trashed_ids") == [["A", "B"]]


def test_a_skipped_file_is_not_used_for_another(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"), days_old=2)
    pull_without_trashing(library, target)
    # The same bytes, taken another day
    library.add("B", ("IMG_1.HEIC", "one"), days_old=3)

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert read(target) == {"IMG_1.HEIC": "one", "IMG_1 (2).HEIC": "one"}


def test_checks_a_skipped_file_before_trashing(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    pull_without_trashing(library, target)
    library.delete = [str(target / "IMG_1.HEIC")]

    result = library.run(target)

    assert result.exit_code == 1
    assert "IMG_1.HEIC is missing or has a wrong size" in result.output
    assert len(library.log("trashed_ids")) == 1


def test_takes_results_in_any_order(library: Library, target: Path) -> None:
    library.add("A", ("IMG_2.HEIC", "two"), ("IMG_2.MOV", "live"), days_old=3)
    add_slow_motion_of(library, "B", "IMG_3.MOV")
    library.add("C", ("IMG_4.HEIC", "four"))
    library.actions["C/0"] = "failed"
    library.reverse = True

    result = library.run(target)

    assert result.exit_code == 1
    assert read(target) == {
        "IMG_2.HEIC": "two",
        "IMG_2.MOV": "live",
        "IMG_3.MOV": "fast",
        "IMG_3 (edited).MOV": "slowed",
    }
    assert library.log("trashed_ids") == [["A", "B"]]
    assert "Problem with IMG_4.HEIC" in result.output


def is_hidden(path: Path) -> bool:
    return bool(path.stat().st_flags & stat.UF_HIDDEN)


def test_a_downloaded_file_is_not_hidden(library: Library, target: Path) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    library.hide = True

    result = library.run(target)

    assert result.exit_code == 0, result.output
    assert not is_hidden(target / "IMG_1.HEIC")


@pytest.mark.parametrize("args", [(), ("--compare-bytes",)])
def test_unhides_a_file_which_is_already_there(
    library: Library, target: Path, args: tuple[str, ...]
) -> None:
    library.add("A", ("IMG_1.HEIC", "one"))
    library.run(target)
    path = target / "IMG_1.HEIC"
    os.chflags(path, stat.UF_HIDDEN)

    result = library.run(target, *args)

    assert result.exit_code == 0, result.output
    assert "already there" in result.output
    assert not is_hidden(path)
