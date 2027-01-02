"""Command line interface"""

import os
import stat
from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from datetime import UTC, datetime
from pathlib import Path
from typing import NoReturn

import click

from cindy import photos
from cindy.exiftool import read_metadata
from cindy.filedates import read_created
from cindy.folders import (
    Salad,
    compare,
    find_locked,
    find_match,
    find_obstacle,
    find_overlap,
    is_companion,
    is_impostor,
    is_locked,
    leave_out_packages,
    list_leftovers,
    merge_problem,
    prevent_downloads,
    scan_collection,
    scan_salad,
    skip_reason,
)
from cindy.journal import Journal, open_journal
from cindy.merge import IMPOSTOR, MergePlan, companion_path, plan_merge
from cindy.packages import find_packages
from cindy.places import ALLOWED_DIRS, PHOTOS_WORD, is_allowed
from cindy.plan import Move, Problem, app_candidates, plan_moves
from cindy.pull import (
    Download,
    count_items,
    describe,
    find_cutoff,
    format_size,
    plan_items,
    sort_oldest_first,
)
from cindy.pulling import download_items, trash_leftovers, trash_pulled
from cindy.quarantine import CREATOR, read_apps
from cindy.todo import File, Match, candidates, index_files, summary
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
    """Sort photos, check a collection, merge directories, or pull from Apple Photos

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
@click.option("--dry-run", is_flag=True, help="Only show what would be done.")
def sort(images_dir: Path, *, force: bool, dry_run: bool) -> None:
    """Move photos and videos in IMAGES_DIR to directories by the date they were taken

    Screenshots go to screenshots, also by date. Screen recordings, memes, files from
    chat apps, downloads from Safari, audio and other files go to directories of their
    own, and so do empty or damaged files of any kind. Other photos and videos without
    a date go to random, by the date the file was created.

    Works in the current directory by default. It's all or nothing: if there's any
    other problem, nothing is moved, or everything is moved back.

    Refuses to work outside of directories meant for photos, unless forced.
    """
    check_place(images_dir, "sort", force=force)

    files, skipped = list_files(images_dir)
    click.echo(f"Reading {len(files)} files in {images_dir.resolve()}")
    metadata = read_metadata(files)
    created = read_created(files)
    undated, images = app_candidates(metadata, created)
    apps = read_apps(undated)
    creators = read_apps(images, attribute=CREATOR)
    plan = plan_moves(metadata, apps=apps, creators=creators, created=created)

    for skip in skipped:
        click.echo(f"Skipping {skip.path.name}: {skip.reason}")

    failures = (*plan.failures, *find_conflicts(plan.moves, images_dir))
    if failures:
        for failure in failures:
            click.echo(f"Problem with {failure.path.name}: {failure.reason}", err=True)
        raise click.ClickException("Nothing was moved")

    if dry_run:
        report_moves(images_dir, images_dir, plan.moves)
        click.echo("Dry run, nothing was moved")
        return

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
@click.option("--dry-run", is_flag=True, help="Only show what would be done.")
def merge(source: Path, target: Path, *, force: bool, dry_run: bool) -> None:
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
    overlap = merge_problem(source, target)
    if overlap:
        raise click.ClickException(f"{overlap}. Nothing was moved")

    click.echo(f"Merging {source} into {target}")

    def on_download(path: Path) -> None:
        size = format_size(path.lstat().st_size)
        name = path.relative_to(source)
        click.echo(f"Downloading {name} from iCloud to compare it ({size})")

    entries, problems = compare(
        source, target, on_download=None if dry_run else on_download
    )
    problems.extend(find_locked(source, entries))
    if problems:
        for problem in problems:
            click.echo(f"Problem with {problem.path}: {problem.reason}", err=True)
        raise click.ClickException("Nothing was moved")
    plan = plan_merge(entries)
    if dry_run:
        report_merge(source, target, plan)
        return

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


@main.command()
@click.argument("salad", type=click.Path(exists=True, file_okay=False, path_type=Path))
@click.argument(
    "collection", type=click.Path(exists=True, file_okay=False, path_type=Path)
)
@click.option(
    "-f",
    "--force",
    is_flag=True,
    help="Use a SALAD outside the allowed directories, after confirming with Touch ID.",
)
@click.option("--dry-run", is_flag=True, help="Compare files without moving them.")
@click.option(
    "--compare-bytes",
    is_flag=True,
    help="Download offloaded candidates of the same size and compare their bytes.",
)
def todo(
    salad: Path, collection: Path, *, force: bool, dry_run: bool, compare_bytes: bool
) -> None:
    """Separate files in SALAD into done and todo using copies in COLLECTION

    Check files in SALAD, including all subdirectories, against the whole collection,
    and keep their structure in done and todo. Local copies must match byte for byte.
    Offloaded files can match by name and size alone, unless you use --compare-bytes.

    Emptied directories go to the Trash. Anything unexpected in SALAD, such as
    hidden files, links or packages, stops it before anything is moved, and so does
    a package in COLLECTION.
    """
    check_place(salad, "sort", force=force)
    outputs = (salad / "done", salad / "todo")
    try:
        check_roots(salad, collection)
        # Resolved, because e.g. "." doesn't tell that it's a package
        collection = collection.resolve()
        found, inventory = scan_both(
            salad, collection, outputs, compare_bytes=compare_bytes
        )
        with nullcontext() if compare_bytes else prevent_downloads():
            moves, counts = plan_todo(
                salad, collection, found.files, inventory, compare_bytes=compare_bytes
            )
            check_outputs(salad, outputs, moves, found.directories)
        if found.directories:
            check_trash()
    except (OSError, TrashError) as e:
        raise click.ClickException(f"{e}. Nothing was moved") from e

    # The rest is inside of them
    emptied = [path for path in found.directories if path.parent == salad]
    if dry_run:
        for directory in emptied:
            click.echo(f"Would move {directory.relative_to(salad)} to the Trash")
        click.echo(counts)
        return

    with all_or_nothing() as transaction:
        for directory in outputs:
            transaction.make_directory(directory)
        for move in moves:
            transaction.make_directory(move.target.parent)
            transaction.move(move)
        transaction.check_stopped()
    # Only now, because there's no way back from the Trash
    try:
        trash_emptied(salad, emptied, found.identities)
    finally:
        # Last, so that it's not lost among the other lines
        click.echo(counts)


def check_roots(salad: Path, collection: Path) -> None:
    """Require two separate directories, neither a link"""
    for root in (salad, collection):
        if not stat.S_ISDIR(root.lstat().st_mode):
            raise OSError(f"{root} must be a real directory")
    overlap = find_overlap(salad, collection)
    if overlap:
        raise OSError(overlap)


def scan_both(
    salad: Path, collection: Path, outputs: Sequence[Path], *, compare_bytes: bool
) -> tuple[Salad, list[File]]:
    """Scan the salad and the collection, and list all problems if there are any"""
    found = scan_salad(salad, outputs, compare_bytes=compare_bytes)
    inventory, directories = scan_collection(collection)
    root = salad.resolve()
    # All at once, because starting osascript is slow
    packages = find_packages(
        [root, *found.directories, collection, *directories],
    )
    for path in (root, collection):
        if path in packages:
            raise OSError(f"{path} is a package")
    found = leave_out_packages(found, packages.intersection(found.directories))
    problems = [
        Problem(problem.path.relative_to(salad), problem.reason)
        for problem in found.problems
    ]
    problems.extend(
        Problem(path, "a package")
        for path in sorted(packages.intersection(directories))
        if packages.isdisjoint(path.parents)
    )
    if problems:
        for problem in problems:
            click.echo(f"Problem with {problem.path}: {problem.reason}", err=True)
        raise click.ClickException("Nothing was moved")
    return found, inventory


def check_outputs(
    salad: Path,
    outputs: Sequence[Path],
    moves: Sequence[Move],
    directories: Sequence[Path],
) -> None:
    """Check both output directories even if one of them will be empty"""
    for directory in (salad, *outputs):
        if not os.path.lexists(directory):
            continue
        if not stat.S_ISDIR(directory.lstat().st_mode):
            raise OSError(f"{directory} must be a real directory")
        if is_locked(directory):
            raise OSError(f"{directory} is locked or not writable")
    for directory in directories:
        if is_locked(directory):
            name = directory.relative_to(salad)
            raise OSError(f"{name} is locked or not writable")
    check_links(salad, moves)
    conflicts = find_conflicts(moves, salad)
    if conflicts:
        raise OSError(
            "\n".join(f"{p.path.relative_to(salad)}: {p.reason}" for p in conflicts)
        )


def check_links(salad: Path, moves: Sequence[Move]) -> None:
    """Refuse to move through links, which would take files elsewhere"""
    for move in moves:
        for parent in move.target.relative_to(salad).parents[:-1]:
            if (salad / parent).is_symlink():
                raise OSError(f"{parent} must be a real directory")


def plan_todo(
    salad: Path,
    collection: Path,
    files: Sequence[File],
    inventory: Sequence[File],
    *,
    compare_bytes: bool,
) -> tuple[list[Move], str]:
    """Show the evidence for each match and plan all moves before making any

    Also return the summary, to be shown at the end.
    """
    offloaded = any(file.offloaded for file in (*files, *inventory))
    if not compare_bytes and offloaded:
        click.echo(
            "Warning: offloaded files can match by name and size alone. "
            "Different files can have the same name and size.",
            err=True,
        )
    index = index_files(inventory)
    moves = []
    matches: list[Match | None] = []
    for source in files:
        name = source.path.relative_to(salad)
        choices = candidates(
            source, index.get(source.size, ()), compare_bytes=compare_bytes
        )
        match = find_match(source, choices, compare_bytes=compare_bytes)
        matches.append(match)
        if match:
            evidence = "bytes" if match.by_bytes else "metadata"
            reason = f"{match.path.relative_to(collection)} (same by {evidence})"
            click.echo(f"Done: {name} matches {reason}")
            moves.append(Move(source.path, salad / "done" / name, reason))
        else:
            click.echo(f"Todo: {name}")
            moves.append(Move(source.path, salad / "todo" / name, "no match"))
    return moves, summary(matches)


def trash_emptied(
    salad: Path,
    directories: Sequence[Path],
    identities: Mapping[Path, os.stat_result],
) -> None:
    """Move the emptied directories to the Trash, as many as possible"""
    trashed = 0
    for directory in directories:
        name = directory.relative_to(salad)
        try:
            leftovers = list_leftovers(directory)
            if leftovers:
                appeared = min(leftovers).relative_to(salad)
                click.echo(f"Problem with {name}: {appeared} appeared", err=True)
                continue
            # Trashing a link would take what it points to, which may be anywhere
            if not os.path.samestat(directory.lstat(), identities[directory]):
                click.echo(f"Problem with {name}: replaced meanwhile", err=True)
                continue
            move_to_trash(directory)
        except (OSError, TrashError) as e:
            click.echo(f"Problem with {name}: {e}", err=True)
        else:
            trashed += 1
    if trashed:
        noun = "directory" if trashed == 1 else "directories"
        click.echo(f"Moved {trashed} emptied {noun} to the Trash")
    if trashed < len(directories):
        raise click.ClickException(
            "Files are sorted, but some directories stay, see above"
        )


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
@click.option(
    "--compare-bytes",
    is_flag=True,
    help="Download also files which seem to be there, and compare them byte for byte.",
)
def pull(directory: Path, *, days: int, dry_run: bool, compare_bytes: bool) -> None:
    """Download photos and videos from Apple Photos to DIRECTORY, then trash them

    Files keep their original bytes and names, nothing is overwritten. A file which is
    in DIRECTORY with the same name, size and date isn't downloaded again. Unedited slow
    motion videos are exported slowed down, too. Items whose files are all downloaded
    are moved to Recently Deleted, after you confirm it in the dialog of macOS.
    Ctrl+C trashes nothing. Details of each file go to a log in DIRECTORY.
    """
    directory = directory.resolve()
    if not dry_run:
        try:
            check_trash()
        except TrashError as e:
            raise click.ClickException(str(e)) from e

    if dry_run:
        run_pull(directory, days, Journal(), dry_run=True, compare_bytes=compare_bytes)
    else:
        with open_journal(directory) as journal:
            run_pull(
                directory, days, journal, dry_run=False, compare_bytes=compare_bytes
            )


def run_pull(
    directory: Path,
    days: int,
    journal: Journal,
    *,
    dry_run: bool,
    compare_bytes: bool,
) -> None:
    """Read Apple Photos, pull or show what would be pulled, and sum up problems"""
    if journal.path:
        journal.say(f"Details are in {journal.path}")
    journal.say("Reading Apple Photos")
    try:
        library = photos.read_library(
            find_cutoff(datetime.now(UTC), days), warn=journal.warn
        )
    except photos.PhotosError as e:
        raise click.ClickException(str(e)) from e
    report_library(library, journal)

    plans, unplanned = plan_items(sort_oldest_first(library.items))
    for problem in unplanned:
        message = f"Problem with {describe(problem.item)}: {problem.reason}"
        if dry_run:
            # Summed up right away
            journal.problems.append(message)
        else:
            journal.problem(message)
    if dry_run:
        report_dry_run(plans)
    else:
        journal.say(
            f"Pulling {count_items(len(plans))} taken in the last {days} days "
            f"into {directory}"
        )
        pull_items(directory, plans, journal, compare_bytes=compare_bytes)

    if journal.problems:
        for message in journal.problems:
            journal.warn(message)
        raise click.ClickException("There were problems, see above")


def pull_items(
    directory: Path,
    plans: Sequence[Sequence[Download]],
    journal: Journal,
    *,
    compare_bytes: bool,
) -> None:
    """Download the items, then trash those which are safe to"""
    try:
        trash_leftovers(directory, journal)
    except TrashError as e:
        raise click.ClickException(str(e)) from e
    try:
        done = download_items(directory, plans, journal, compare_bytes=compare_bytes)
    except photos.PhotosError as e:
        journal.problem(f"Nothing was trashed: {e}")
    else:
        trash_pulled(done, journal)


def report_library(library: photos.Library, journal: Journal) -> None:
    """Say what's in Apple Photos and won't be pulled"""
    if library.audio:
        journal.say(f"Leaving out {library.audio} audio items")
    if library.undeletable:
        journal.say(
            f"Leaving out {count_items(library.undeletable)} which can't be deleted"
        )
    if library.older:
        journal.say(f"Leaving {library.older} older items alone")
    if library.newest:
        # Shows whether the phone has uploaded everything
        newest = library.newest.astimezone()
        journal.say(f"The newest item was taken on {newest:%Y-%m-%d %H:%M}")


def report_dry_run(plans: Sequence[Sequence[Download]]) -> None:
    """Say how much would be downloaded"""
    summary = f"Would pull {count_items(len(plans))}"
    if plans:
        size = sum(download.size for plan in plans for download in plan)
        # Items are chosen oldest first
        first = plans[0][0].item.taken.astimezone()
        last = plans[-1][0].item.taken.astimezone()
        summary += (
            f", {format_size(size)}, taken from {first:%Y-%m-%d} to {last:%Y-%m-%d}"
        )
    click.echo(summary)


def report_moves(source: Path, target: Path, moves: Iterable[Move]) -> None:
    """Say what would be moved, with paths relative to the directories"""
    for move in moves:
        name = move.source.relative_to(source)
        new_name = move.target.relative_to(target)
        click.echo(f"Would move {name} to {new_name}, using {move.reason}")


def report_merge(source: Path, target: Path, plan: MergePlan) -> None:
    """Say what the merge would do"""
    report_moves(source, target, plan.moves)
    for path in plan.duplicates:
        name = path.relative_to(source)
        click.echo(f"Would trash {name}, the target has the same file")
    for path in plan.unread:
        name = path.relative_to(source)
        click.echo(
            f"Would trash or rename {name}, the target has a file of the same size, "
            "but comparing them needs a download from iCloud"
        )
    if plan.unread:
        size = format_size(sum(path.lstat().st_size for path in plan.unread))
        click.echo(
            f"Would download from iCloud to compare: {len(plan.unread)} ({size})"
        )
    click.echo(f"Would move {source} to the Trash")
    click.echo("Dry run, nothing was moved")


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
        reason = skip_reason(path, path.lstat().st_mode)
        if reason:
            skipped.append(Problem(path, reason))
        else:
            files.append(path)
    return files, skipped


def find_conflicts(moves: Iterable[Move], base: Path) -> list[Problem]:
    """Find moves that would overwrite something or can't be done"""
    conflicts: list[Problem] = []
    for move in moves:
        conflict = find_conflict(move, base)
        if conflict:
            conflicts.append(Problem(move.source, conflict))
    return conflicts


def find_conflict(move: Move, base: Path) -> str | None:
    """Explain why the move can't be done, or return None if it can"""
    companion = companion_path(move.source)
    if os.path.lexists(companion) and is_impostor(companion):
        return f"{companion.name} is {IMPOSTOR}"
    if is_locked(move.source) or (os.path.lexists(companion) and is_locked(companion)):
        return "locked"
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
