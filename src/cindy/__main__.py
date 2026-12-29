"""Command line interface"""

import filecmp
import os
from collections.abc import Iterable, Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import NoReturn
from uuid import uuid4

import click

from cindy import photos
from cindy.exiftool import read_metadata
from cindy.filedates import set_dates
from cindy.folders import (
    compare,
    find_locked,
    find_obstacle,
    find_overlap,
    is_companion,
    is_impostor,
    is_locked,
    list_leftovers,
    move_safely,
)
from cindy.merge import IMPOSTOR, companion_path, plan_merge
from cindy.places import ALLOWED_DIRS, PHOTOS_WORD, is_allowed
from cindy.plan import Move, Problem, plan_moves
from cindy.pull import (
    Download,
    Item,
    choose_items,
    choose_name,
    count_items,
    describe,
    find_trashable,
    find_versions,
    format_size,
    is_temporary_name,
    plan_items,
    temporary_name,
)
from cindy.quarantine import read_apps
from cindy.touchid import NotConfirmedError, confirm
from cindy.transaction import Transaction
from cindy.trash import TrashError, check_trash, move_to_trash


class DefaultGroup(click.Group):
    """Commands where sorting is the default one, so that its name can be left out"""

    def parse_args(self, ctx: click.Context, args: list[str]) -> list[str]:
        """Add the name of the default command if there's none"""
        if not args or args[0] not in {*self.commands, "--help"}:
            args = ["sort", *args]
        return super().parse_args(ctx, args)


@click.group(cls=DefaultGroup)
def main() -> None:
    """Sort photos to directories, merge directories, or pull from Apple Photos

    Sorting is the default, so "cindy DIRECTORY" is the same as "cindy sort DIRECTORY".
    """


@main.command()
@click.argument(
    "images_dir", type=click.Path(exists=True, path_type=Path), default=Path.cwd
)
@click.option(
    "-f",
    "--force",
    is_flag=True,
    help="Sort a directory which isn't allowed, after confirming it with Touch ID.",
)
def sort(images_dir: Path, *, force: bool) -> None:
    """Move photos and videos in IMAGES_DIR to directories by the date they were taken

    Screenshots, screen recordings, memes, files from chat apps, audio and other files
    go to directories of their own, and so do empty or damaged files of any kind.
    Works in the current directory by default. It's all or nothing: if there's any
    other problem, nothing is moved, or everything is moved back.

    Refuses to work outside of directories meant for photos, unless forced.
    """
    check_place(images_dir, "sort", force=force)

    files, skipped = list_files(images_dir)
    click.echo(f"Reading {len(files)} files in {images_dir.resolve()}")
    metadata = read_metadata(files)
    # Skipped are undated files, and only for those the app which saved them matters
    apps = read_apps([skip.path for skip in plan_moves(metadata).skipped])
    plan = plan_moves(metadata, apps=apps)

    for skip in (*skipped, *plan.skipped):
        click.echo(f"Skipping {skip.path.name}: {skip.reason}")

    failures = (*plan.failures, *find_conflicts(plan.moves))
    if failures:
        for failure in failures:
            click.echo(f"Problem with {failure.path.name}: {failure.reason}", err=True)
        raise click.ClickException("Nothing was moved")

    with all_or_nothing() as transaction:
        for move in plan.moves:
            target = move.target.relative_to(images_dir)
            click.echo(f"Moving {move.source.name} to {target}, using {move.reason}")
            transaction.make_directory(move.target.parent)
            transaction.move(move)
        transaction.check_stopped()


@main.command()
@click.argument("source", type=click.Path(exists=True, file_okay=False, path_type=Path))
@click.argument("target", type=click.Path(exists=True, file_okay=False, path_type=Path))
@click.option(
    "-f",
    "--force",
    is_flag=True,
    help="Merge directories which aren't allowed, after confirming it with Touch ID.",
)
def merge(source: Path, target: Path, *, force: bool) -> None:
    """Move everything from SOURCE to TARGET, including subdirectories

    Subdirectories which are in both are merged, too. If TARGET already has a file of
    the same name, identical files stay in SOURCE and different ones are moved under
    a new name, e.g. x (2).jpg. Then SOURCE goes to the Trash with what's left in it.

    Files in TARGET are never changed. It's all or nothing: if there's any problem,
    nothing is moved, or everything is moved back.
    """
    source, target = source.resolve(), target.resolve()
    for directory in (source, target):
        check_place(directory, "merge", force=force)
    try:
        check_trash()
    except TrashError as e:
        raise click.ClickException(str(e)) from e
    overlap = find_overlap(source, target)
    if overlap:
        raise click.ClickException(f"{overlap}. Nothing was moved")

    click.echo(f"Merging {source} into {target}")
    entries, problems = compare(source, target)
    problems.extend(find_locked(source, entries))
    if problems:
        for problem in problems:
            click.echo(f"Problem with {problem.path}: {problem.reason}", err=True)
        raise click.ClickException("Nothing was moved")
    plan = plan_merge(entries)

    with all_or_nothing() as transaction:
        for move in plan.moves:
            name = move.source.relative_to(source)
            new_name = move.target.relative_to(target)
            click.echo(f"Moving {name} to {new_name}, using {move.reason}")
            transaction.move(move)
        transaction.check_stopped()
        # The last step, there's no way back from it
        trash_rest(source, plan.duplicates)
    click.echo(f"Moved {source} to the Trash")


@dataclass(frozen=True, slots=True)
class Pulled:
    """A downloaded item, and where its files are, with the sizes they should have"""

    item: Item
    files: tuple[tuple[Path, int], ...]


@main.command()
@click.argument(
    "directory",
    type=click.Path(exists=True, file_okay=False, writable=True, path_type=Path),
)
@click.option(
    "--since-days-ago",
    "days",
    type=click.IntRange(min=1),
    default=30,
    show_default=True,
    help="Pull photos and videos taken in this many last days.",
)
@click.option("--dry-run", is_flag=True, help="Only show what would be pulled.")
def pull(directory: Path, *, days: int, dry_run: bool) -> None:
    """Download photos and videos from Apple Photos to DIRECTORY, then trash them

    Files keep their original bytes and names, nothing is overwritten. Items whose
    files are all downloaded are moved to Recently Deleted, after you confirm it
    with Touch ID and then in the dialog of macOS. Ctrl+C trashes nothing.
    """
    directory = directory.resolve()
    if not dry_run:
        try:
            check_trash()
        except TrashError as e:
            raise click.ClickException(str(e)) from e

    click.echo("Reading Apple Photos, which takes a while for a large library")
    try:
        library = photos.read_library()
    except photos.PhotosError as e:
        raise click.ClickException(str(e)) from e
    chosen, older = choose_items(library.items, datetime.now(UTC), days)
    report_library(library, older)

    plans, unplanned = plan_items(chosen)
    problems = [
        f"Problem with {describe(problem.item)}: {problem.reason}"
        for problem in unplanned
    ]
    if dry_run:
        report_dry_run(plans)
    else:
        click.echo(
            f"Pulling {count_items(len(plans))} taken in the last {days} days "
            f"into {directory}"
        )
        pull_items(directory, plans, problems)

    if problems:
        for problem in problems:
            click.echo(problem, err=True)
        raise click.ClickException("There were problems, see above")


def pull_items(
    directory: Path, plans: Sequence[Sequence[Download]], problems: list[str]
) -> None:
    """Download the items, then trash those which are safe to"""
    try:
        trash_leftovers(directory)
    except TrashError as e:
        raise click.ClickException(str(e)) from e
    try:
        done = download_items(directory, plans, problems)
    except photos.PhotosError as e:
        problems.append(f"Nothing was trashed: {e}")
    else:
        trash_pulled(done, problems)


def report_library(library: photos.Library, older: int) -> None:
    """Say what's in Apple Photos and won't be pulled"""
    if library.audio:
        click.echo(f"Leaving out {library.audio} audio items")
    if library.undeletable:
        click.echo(
            f"Leaving out {count_items(library.undeletable)} which can't be deleted"
        )
    if older:
        click.echo(f"Leaving {older} older items alone")
    if library.items:
        # Shows whether the phone has uploaded everything
        newest = max(item.taken for item in library.items).astimezone()
        click.echo(f"The newest item was taken on {newest:%Y-%m-%d %H:%M}")


def report_dry_run(plans: Sequence[Sequence[Download]]) -> None:
    """Say how much would be downloaded"""
    summary = f"Would pull {count_items(len(plans))}"
    if plans:
        size = sum(download.resource.size or 0 for plan in plans for download in plan)
        # Items are chosen oldest first
        first = plans[0][0].item.taken.astimezone()
        last = plans[-1][0].item.taken.astimezone()
        summary += (
            f", {format_size(size)}, taken from {first:%Y-%m-%d} to {last:%Y-%m-%d}"
        )
    click.echo(summary)


def trash_leftovers(directory: Path) -> None:
    """Move incomplete files of an interrupted run to the Trash"""
    for path in sorted(directory.iterdir()):
        if is_temporary_name(path.name) and path.is_file() and not path.is_symlink():
            click.echo(f"Trashing {path.name}, left from an interrupted run")
            move_to_trash(path)


def download_items(
    directory: Path, plans: Sequence[Sequence[Download]], problems: list[str]
) -> list[Pulled]:
    """Download all files, and return the items which have all of them in place"""
    pending = [
        (download, directory / temporary_name(uuid4().hex))
        for plan in plans
        for download in plan
    ]
    files: dict[str, list[tuple[Path, int]]] = {}
    jobs = [make_job(download, temporary) for download, temporary in pending]
    try:
        # Closing stops the script, so that it doesn't write anymore
        with closing(photos.download(jobs)) as results:
            for number, result in enumerate(results):
                download, temporary = pending[number]
                if result.status == "no space":
                    message = "Not enough free space, stopped downloading"
                    click.echo(message)
                    problems.append(message)
                    continue
                name = describe(download.item)
                if result.status == "failed":
                    problems.append(f"Problem with {name}: {result.reason}")
                    continue
                try:
                    path = keep_file(temporary, download)
                except OSError as e:
                    problems.append(f"Problem with {name}: {e}")
                    continue
                size = download.resource.size or 0
                files.setdefault(download.item.id, []).append((path, size))
    finally:
        trash_temporary((temporary for _, temporary in pending), problems)
    return [
        Pulled(plan[0].item, tuple(files[plan[0].item.id]))
        for plan in plans
        if len(files.get(plan[0].item.id, [])) == len(plan)
    ]


def make_job(download: Download, path: Path) -> photos.Job:
    """Ask the script to download the file to the path"""
    resource = download.resource
    return photos.Job(
        download.item.id,
        resource.index,
        resource.name,
        resource.kind,
        resource.size or 0,
        str(path),
    )


def keep_file(temporary: Path, download: Download) -> Path:
    """Give the downloaded file its name, or find the identical one already there"""
    size = temporary.stat().st_size
    if size != download.resource.size:
        raise OSError(f"got {size} of {download.resource.size} bytes")
    set_dates(temporary, download.item.taken)
    directory = temporary.parent
    names = [path.name for path in directory.iterdir()]
    for name in find_versions(download.name, names):
        path = directory / name
        if (
            not path.is_symlink()
            and path.is_file()
            and filecmp.cmp(path, temporary, shallow=False)
        ):
            click.echo(f"Already there: {name}")
            return path
    path = directory / choose_name(download.name, names)
    move_safely(temporary, path)
    click.echo(f"Downloaded {path.name}")
    return path


def trash_temporary(paths: Iterable[Path], problems: list[str]) -> None:
    """Move files which didn't get their names to the Trash"""
    for path in paths:
        if os.path.lexists(path):
            try:
                move_to_trash(path)
            except TrashError as e:
                problems.append(str(e))


def trash_pulled(done: Sequence[Pulled], problems: list[str]) -> None:
    """Move downloaded items to Recently Deleted, if it's still safe"""
    if not done:
        return
    click.echo("Reading Apple Photos again before trashing")
    try:
        library = photos.read_library()
        ready = find_ready(done, library.items, problems)
        if not ready:
            return
        confirm(f"move {count_items(len(ready))} to Recently Deleted in Apple Photos")
        if photos.trash(item.id for item in ready):
            click.echo(f"Moved {count_items(len(ready))} to Recently Deleted")
        else:
            problems.append("Nothing was trashed, you declined it in macOS")
    except photos.PhotosError as e:
        problems.append(f"Nothing was trashed: {e}")
    except NotConfirmedError as e:
        problems.append(f"Nothing was trashed, not confirmed with Touch ID: {e}")


def find_ready(
    done: Sequence[Pulled], current: Iterable[Item], problems: list[str]
) -> list[Item]:
    """Choose items which haven't changed, and whose files are still in place"""
    same = {item.id for item in find_trashable((each.item for each in done), current)}
    ready: list[Item] = []
    for pulled in done:
        name = describe(pulled.item)
        if pulled.item.id not in same:
            problems.append(f"Problem with {name}: changed or gone in Apple Photos")
            continue
        wrong = [path for path, size in pulled.files if not is_file_of(path, size)]
        if wrong:
            problems.append(
                f"Problem with {name}: {wrong[0].name} is missing or has a wrong size"
            )
            continue
        ready.append(pulled.item)
    return ready


def is_file_of(path: Path, size: int) -> bool:
    """Tell whether there's a file of the size, not a link"""
    return not path.is_symlink() and path.is_file() and path.stat().st_size == size


def trash_rest(source: Path, duplicates: Sequence[Path]) -> None:
    """Move the merged directory to the Trash, if there are only duplicates left"""
    for path in duplicates:
        click.echo(f"Trashing {path.relative_to(source)}, the target has the same file")
    unexpected = list_leftovers(source) - set(duplicates)
    if unexpected:
        raise FileExistsError(f"{min(unexpected)} appeared during the merge")
    move_to_trash(source)


@contextmanager
def all_or_nothing() -> Iterator[Transaction]:
    """Undo everything done in the transaction if anything fails or is interrupted"""
    transaction = Transaction()
    with transaction.delay_signals():
        try:
            yield transaction
        except BaseException as e:  # noqa: BLE001
            undo(transaction, reason=str(e) or "Interrupted")


def undo(transaction: Transaction, reason: str) -> NoReturn:
    """Move everything back and stop with an error"""
    problems, empty = transaction.undo()
    for problem in (*problems, *empty):
        click.echo(f"Problem with {problem.path}: {problem.reason}", err=True)
    if problems:
        result = "Some files couldn't be moved back, see above"
    elif empty:
        result = "Everything was moved back, but empty directories stay, see above"
    else:
        result = "Everything was moved back"
    raise click.ClickException(f"{reason}. {result}")


def check_place(directory: Path, action: str, *, force: bool) -> None:
    """Stop unless the directory is allowed, or the user confirms it"""
    directory = directory.resolve()
    allowed_dirs = [allowed.resolve() for allowed in ALLOWED_DIRS]
    if is_allowed(directory, allowed_dirs):
        return
    if not force:
        raise click.ClickException(
            f"Refusing to {action} {directory}. It must be inside "
            f"{', '.join(map(str, ALLOWED_DIRS))}, or a directory in its path "
            f'must have "{PHOTOS_WORD}" in the name (upper or lower case). '
            f"Use --force to {action} it anyway, you'll have to confirm it "
            "with Touch ID"
        )
    try:
        confirm(f"{action} all files in {directory}")
    except NotConfirmedError as e:
        raise click.ClickException(f"Not confirmed with Touch ID: {e}") from e


def list_files(directory: Path) -> tuple[list[Path], list[Problem]]:
    """List files to read, and separately everything to skip"""
    files: list[Path] = []
    skipped: list[Problem] = []
    for path in sorted(directory.iterdir()):
        if is_companion(path):
            # Goes where its file goes
            continue
        # E.g. .DS_Store, or .localized, which is empty and exiftool fails on it
        if path.name.startswith("."):
            skipped.append(Problem(path, "hidden"))
        elif path.is_symlink():
            # Relative links would stop working
            skipped.append(Problem(path, "a link"))
        elif not path.is_file():
            skipped.append(Problem(path, "not a file"))
        else:
            files.append(path)
    return files, skipped


def find_conflicts(moves: Iterable[Move]) -> list[Problem]:
    """Find moves that would overwrite something or can't be done"""
    conflicts: list[Problem] = []
    for move in moves:
        conflict = find_conflict(move)
        if conflict:
            conflicts.append(Problem(move.source, conflict))
    return conflicts


def find_conflict(move: Move) -> str | None:
    """Explain why the move can't be done, or return None if it can"""
    if is_locked(move.source):
        return "locked"
    companion = companion_path(move.source)
    if is_impostor(companion):
        return f"{companion.name} is {IMPOSTOR}"
    base = move.source.parent
    target = move.target.relative_to(base)
    # Outermost first, leaving out the last one, which is the base itself
    for relative in reversed(target.parents[:-1]):
        directory = base / relative
        if not os.path.lexists(directory):
            return None
        if not directory.is_dir():
            return f"{relative} is not a directory"
        if not os.access(directory, os.W_OK | os.X_OK):
            return f"{relative} is not writable"
    obstacle = find_obstacle(move.target)
    return f"{obstacle.relative_to(base)} already exists" if obstacle else None


if __name__ == "__main__":
    main()
