"""Runs photos.swift, which talks to Apple Photos"""

import json
import os
import select
import subprocess
import tempfile
from collections.abc import Callable, Generator, Iterable, Mapping
from contextlib import closing, suppress
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import IO, cast

import click

from cindy.pull import Item, Resource

SCRIPT = Path(__file__).with_name("photos.swift")

COMMAND = ("swift", str(SCRIPT))

REFUSED = (
    "Cindy has no access to Apple Photos. Allow it in System Settings > "
    "Privacy & Security > Photos, for the app where the terminal runs, "
    "then run Cindy again"
)

# Seconds between looking for warnings of a script which prints nothing else
PATIENCE = 0.2

# Gets each line the script writes to stderr
type Warn = Callable[[str], None]


def show_warning(line: str) -> None:
    """Show the line as it is"""
    click.echo(line, err=True)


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

    job: Job
    status: str
    reason: str | None


# What tells a job from the others. A rendering has the index of its video
type Key = tuple[str, int, bool]


def job_key(job: Job) -> Key:
    """Say what the script answers with to tell which job it means"""
    return job.id, job.index, job.rendered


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


def parse_result(line: str, waiting: Mapping[Key, Job]) -> Result:
    """Read the result of one of the jobs which are waiting for theirs"""
    fields = _fields(
        _line(line),
        frozenset({"id", "index", "rendered", "result"}),
        frozenset({"reason"}),
    )
    key = (_str(fields["id"]), _int(fields["index"]), _bool(fields["rendered"]))
    if key not in waiting:
        raise PhotosError(f"unexpected line from Photos: {line.strip()!r}")
    status = _str(fields["result"])
    if status not in {"done", "failed", "no space"}:
        raise PhotosError(f"unknown result {status!r} from Photos")
    if (status == "failed") != ("reason" in fields):
        raise PhotosError(f"result {status!r} from Photos with a wrong reason")
    reason = _str(fields["reason"]) if status == "failed" else None
    return Result(waiting[key], status, reason)


def parse_trash(output: str) -> bool:
    """Tell whether the items were moved to Recently Deleted, not declined"""
    lines = output.splitlines()
    if len(lines) != 1:
        raise PhotosError(f"Photos printed {len(lines)} lines instead of one")
    status = _str(_fields(_line(lines[0]), frozenset({"result"}))["result"])
    if status not in {"done", "declined"}:
        raise PhotosError(f"unknown result {status!r} from Photos")
    return status == "done"


def read_library(since: datetime, *, warn: Warn = show_warning) -> Library:
    """Read photos and videos taken since then which can be deleted"""
    return parse_list(_output(("list", str(since.timestamp())), "", warn))


def look_up(ids: Iterable[str], *, warn: Warn = show_warning) -> tuple[Item, ...]:
    """Read those of the items which are there, and all shots of their bursts"""
    return parse_items(_output(("lookup",), _lines(ids), warn))


def download(jobs: Iterable[Job], *, warn: Warn = show_warning) -> Generator[Result]:
    """Download the files, a few at once, yielding each result as soon as it's known

    So the results come in any order, except for "no space", which is the last one.
    Stopping the iteration stops the script.
    """
    job_list = tuple(jobs)
    waiting = {job_key(job): job for job in job_list}
    stopped = False
    with closing(_run(("download",), job_input(job_list), warn)) as lines:
        for line in lines:
            if stopped:
                raise PhotosError(f"unexpected line from Photos: {line.strip()!r}")
            result = parse_result(line, waiting)
            del waiting[job_key(result.job)]
            stopped = result.status == "no space"
            yield result
    if not stopped and waiting:
        results = len(job_list) - len(waiting)
        raise PhotosError(f"Photos stopped after {results} of {len(job_list)} files")


def trash(ids: Iterable[str], *, warn: Warn = show_warning) -> bool:
    """Move the items to Recently Deleted, return False if the user declined"""
    return parse_trash(_output(("trash",), _lines(ids), warn))


def _lines(ids: Iterable[str]) -> str:
    return "".join(f"{item_id}\n" for item_id in ids)


def _output(args: tuple[str, ...], text: str, warn: Warn) -> str:
    return "".join(f"{line}\n" for line in _run(args, text, warn))


def _run(args: tuple[str, ...], text: str, warn: Warn) -> Generator[str]:
    """Run the script, yielding lines it prints, and passing on those of stderr

    Raises PhotosError if the script fails. Closing stops the script.
    """
    # A file, because a pipe nobody reads would fill up and block the script. Read
    # through another handle, so that it doesn't move where the script writes
    with (
        tempfile.NamedTemporaryFile() as errors,
        Path(errors.name).open("rb") as reader,
    ):
        process = subprocess.Popen(  # noqa: S603
            [*COMMAND, *args],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=errors,
        )
        stdin = cast("IO[bytes]", process.stdin)
        stdout = cast("IO[bytes]", process.stdout)
        unfinished = b""

        def pass_on(*, rest: bool = False) -> None:
            nonlocal unfinished
            new = reader.read()
            *complete, unfinished = (unfinished + new).split(b"\n")
            if rest and unfinished:
                complete.append(unfinished)
                unfinished = b""
            for line in complete:
                warn(line.decode(errors="replace"))

        try:
            # The script reads all of it before it does anything, so this can't block.
            # If it ends before that, its exit status and output say why
            with suppress(BrokenPipeError):
                stdin.write(text.encode())
            with suppress(BrokenPipeError):
                stdin.close()
            buffer = b""
            while True:
                ready, _, _ = select.select([stdout], [], [], PATIENCE)
                pass_on()
                if not ready:
                    continue
                chunk = os.read(stdout.fileno(), 65536)
                if not chunk:
                    break
                *printed, buffer = (buffer + chunk).split(b"\n")
                for line in printed:
                    yield line.decode()
            if buffer:
                yield buffer.decode()
            process.wait()
        finally:
            if process.poll() is None:
                process.terminate()
            process.wait()
            stdout.close()
            pass_on(rest=True)
        _check_exit(process.returncode)


def _check_exit(code: int) -> None:
    # Why it failed, it has said on stderr, which has been passed on
    if code != 0:
        raise PhotosError(f"{SCRIPT.name} failed with exit status {code}")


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
