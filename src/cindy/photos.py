"""Runs photos.swift, which talks to Apple Photos"""

import json
import subprocess
import tempfile
from collections.abc import Generator, Iterable
from contextlib import suppress
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import IO, cast

from cindy.pull import Item, Resource

SCRIPT = Path(__file__).with_name("photos.swift")

COMMAND = ("swift", str(SCRIPT))

REFUSED = (
    "Cindy has no access to Apple Photos. Allow it in System Settings > "
    "Privacy & Security > Photos, for the app where the terminal runs, "
    "then run Cindy again"
)


class PhotosError(Exception):
    """Apple Photos can't be read or changed, or the script answered unexpectedly"""


@dataclass(frozen=True, slots=True)
class Library:
    """What's in Apple Photos since a date

    Audio and items which can't be deleted are left out, only counted. So are older
    items, except for shots of a burst which has a shot since the date. The newest
    date is of all items but the left out ones.
    """

    items: tuple[Item, ...]
    audio: int
    undeletable: int
    older: int
    newest: datetime | None


@dataclass(frozen=True, slots=True)
class Job:
    """A file of an item to download, and the path to save it at"""

    id: str
    index: int
    name: str
    kind: int
    size: int
    path: str
    rendered: bool


@dataclass(frozen=True, slots=True)
class Result:
    """What happened to a job, with a reason only if it failed"""

    id: str
    index: int
    status: str
    reason: str | None


def job_line(job: Job) -> str:
    """Describe the job as the script reads it"""
    return json.dumps(
        {
            "id": job.id,
            "index": job.index,
            "name": job.name,
            "kind": job.kind,
            "size": job.size,
            "path": job.path,
            "rendered": job.rendered,
        }
    )


def job_input(jobs: Iterable[Job]) -> str:
    """Describe the jobs, one per line"""
    return "".join(f"{job_line(job)}\n" for job in jobs)


def parse_list(output: str) -> Library:
    """Read the items, then the counts of the others"""
    lines = output.splitlines()
    if not lines:
        raise PhotosError("Photos printed nothing")
    summary = _fields(
        _line(lines[-1]), frozenset({"audio", "undeletable", "older", "newest"})
    )
    newest = summary["newest"]
    return Library(
        tuple(_item(_line(line)) for line in lines[:-1]),
        _int(summary["audio"]),
        _int(summary["undeletable"]),
        _int(summary["older"]),
        None if newest is None else _date(newest),
    )


def parse_items(output: str) -> tuple[Item, ...]:
    """Read the items which were looked up"""
    return tuple(_item(_line(line)) for line in output.splitlines())


def parse_result(line: str, job: Job) -> Result:
    """Read the result of the job, which has to be the one for it"""
    fields = _fields(
        _line(line), frozenset({"id", "index", "result"}), frozenset({"reason"})
    )
    result_id = _str(fields["id"])
    index = _int(fields["index"])
    if result_id != job.id or index != job.index:
        raise PhotosError(
            f"Photos answered for {result_id!r} {index} instead of the job"
        )
    status = _str(fields["result"])
    if status not in {"done", "failed", "no space"}:
        raise PhotosError(f"unknown result {status!r} from Photos")
    if (status == "failed") != ("reason" in fields):
        raise PhotosError(f"result {status!r} from Photos with a wrong reason")
    reason = _str(fields["reason"]) if status == "failed" else None
    return Result(result_id, index, status, reason)


def parse_trash(output: str) -> bool:
    """Tell whether the items were moved to Recently Deleted, not declined"""
    lines = output.splitlines()
    if len(lines) != 1:
        raise PhotosError(f"Photos printed {len(lines)} lines instead of one")
    status = _str(_fields(_line(lines[0]), frozenset({"result"}))["result"])
    if status not in {"done", "declined"}:
        raise PhotosError(f"unknown result {status!r} from Photos")
    return status == "done"


def read_library(since: datetime) -> Library:
    """Read photos and videos taken since then which can be deleted"""
    result = subprocess.run(  # noqa: S603
        [*COMMAND, "list", str(since.timestamp())],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        check=False,
        encoding="utf-8",
    )
    _check_exit(result.returncode, result.stderr)
    return parse_list(result.stdout)


def look_up(ids: Iterable[str]) -> tuple[Item, ...]:
    """Read those of the items which are there, and all shots of their bursts"""
    return parse_items(_run_with_ids("lookup", ids))


def download(jobs: Iterable[Job]) -> Generator[Result]:
    """Download the files one by one, yielding each result as soon as it's known

    Stopping the iteration stops the script.
    """
    job_list = tuple(jobs)
    # A file, because a pipe nobody reads would fill up and block the script
    errors = tempfile.TemporaryFile("w+", encoding="utf-8")  # noqa: SIM115
    process = subprocess.Popen(  # noqa: S603
        [*COMMAND, "download"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=errors,
        text=True,
        encoding="utf-8",
    )
    stdin = cast("IO[str]", process.stdin)
    stdout = cast("IO[str]", process.stdout)
    results = 0
    stopped = False
    try:
        # The script reads all jobs before it downloads anything, so this can't block.
        # If it ends before that, its exit status and output say why
        with suppress(BrokenPipeError):
            stdin.write(job_input(job_list))
        with suppress(BrokenPipeError):
            stdin.close()
        for line in stdout:
            if results == len(job_list):
                raise PhotosError(f"unexpected line from Photos: {line.strip()!r}")
            result = parse_result(line, job_list[results])
            results += 1
            yield result
            if result.status == "no space":
                stopped = True
                break
        process.wait()
        errors.seek(0)
        _check_exit(process.returncode, errors.read())
        if not stopped and results < len(job_list):
            raise PhotosError(
                f"Photos stopped after {results} of {len(job_list)} files"
            )
    finally:
        if process.poll() is None:
            process.terminate()
        process.wait()
        stdout.close()
        errors.close()


def trash(ids: Iterable[str]) -> bool:
    """Move the items to Recently Deleted, return False if the user declined"""
    return parse_trash(_run_with_ids("trash", ids))


def _run_with_ids(command: str, ids: Iterable[str]) -> str:
    result = subprocess.run(  # noqa: S603
        [*COMMAND, command],
        input="".join(f"{item_id}\n" for item_id in ids),
        capture_output=True,
        check=False,
        encoding="utf-8",
    )
    _check_exit(result.returncode, result.stderr)
    return result.stdout


def _check_exit(code: int, error: str) -> None:
    if code != 0:
        raise PhotosError(error.strip() or f"exit status {code}")


def _line(line: str) -> object:
    try:
        value: object = json.loads(line)
    except json.JSONDecodeError as error:
        raise PhotosError(f"unreadable line from Photos: {line!r}") from error
    if value == {"result": "refused"}:
        raise PhotosError(REFUSED)
    return value


def _fields(
    value: object, required: frozenset[str], optional: frozenset[str] = frozenset()
) -> dict[str, object]:
    if (
        not isinstance(value, dict)
        or not required <= value.keys() <= required | optional
    ):
        raise PhotosError(f"unexpected line from Photos: {value!r}")
    return value


def _str(value: object) -> str:
    if not isinstance(value, str):
        raise PhotosError(f"expected text from Photos, got {value!r}")
    return value


def _int(value: object) -> int:
    if type(value) is not int:
        raise PhotosError(f"expected a whole number from Photos, got {value!r}")
    return value


def _bool(value: object) -> bool:
    if not isinstance(value, bool):
        raise PhotosError(f"expected true or false from Photos, got {value!r}")
    return value


def _date(value: object) -> datetime:
    try:
        date = datetime.fromisoformat(_str(value))
    except ValueError as error:
        raise PhotosError(f"unreadable date from Photos: {value!r}") from error
    if date.tzinfo is None:
        raise PhotosError(f"date from Photos without a time zone: {value!r}")
    return date


def _item(value: object) -> Item:
    fields = _fields(
        value,
        frozenset({"id", "taken", "changed", "burst", "slow_motion", "resources"}),
    )
    resources = fields["resources"]
    if not isinstance(resources, list):
        raise PhotosError(f"expected a list of files from Photos, got {resources!r}")
    return Item(
        _str(fields["id"]),
        _date(fields["taken"]),
        _date(fields["changed"]),
        tuple(_resource(resource) for resource in resources),
        _burst(fields["burst"]),
        _bool(fields["slow_motion"]),
    )


def _burst(value: object) -> str | None:
    if value is None:
        return None
    if not value:
        raise PhotosError("an empty burst ID from Photos")
    return _str(value)


def _resource(value: object) -> Resource:
    fields = _fields(value, frozenset({"index", "kind", "name", "size"}))
    size = fields["size"]
    return Resource(
        _int(fields["index"]),
        _int(fields["kind"]),
        _str(fields["name"]),
        None if size is None else _int(size),
    )
