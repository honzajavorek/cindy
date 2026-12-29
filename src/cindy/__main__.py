"""Command line interface"""

import os
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import NoReturn

import click

from cindy.exiftool import read_metadata
from cindy.folders import (
    compare,
    find_locked,
    find_obstacle,
    find_overlap,
    is_locked,
    list_leftovers,
    move_safely,
)
from cindy.merge import plan_merge
from cindy.places import ALLOWED_DIRS, PHOTOS_WORD, is_allowed
from cindy.plan import Move, Problem, plan_moves
from cindy.quarantine import read_apps
from cindy.touchid import NotConfirmedError, confirm
from cindy.transaction import Transaction, interruptible, uninterruptible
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
    """Sort photos and videos to directories, or merge two directories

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
    Works in the current directory by default. If there's any other problem, e.g. a
    file can't be read, nothing is moved.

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

    for count, move in enumerate(plan.moves):
        target = move.target.relative_to(images_dir)
        click.echo(f"Moving {move.source.name} to {target}, using {move.reason}")
        try:
            move.target.parent.mkdir(parents=True, exist_ok=True)
            move_safely(move.source, move.target)
        except OSError as e:
            raise click.ClickException(
                f"{e}. Moved {count} of {len(plan.moves)} files, run again for the rest"
            ) from e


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

    transaction = Transaction()
    with interruptible():
        try:
            for move in plan.moves:
                name = move.source.relative_to(source)
                new_name = move.target.relative_to(target)
                click.echo(f"Moving {name} to {new_name}, using {move.reason}")
                transaction.move(move)
            # The last step, there's no way back from it
            trash_rest(source, plan.duplicates)
        except BaseException as e:  # noqa: BLE001
            with uninterruptible():
                undo(transaction, reason=str(e) or "Interrupted")
    click.echo(f"Moved {source} to the Trash")


def trash_rest(source: Path, duplicates: Sequence[Path]) -> None:
    """Move the merged directory to the Trash, if there are only duplicates left"""
    for path in duplicates:
        click.echo(f"Trashing {path.relative_to(source)}, the target has the same file")
    unexpected = list_leftovers(source) - set(duplicates)
    if unexpected:
        raise FileExistsError(f"{min(unexpected)} appeared during the merge")
    with uninterruptible():
        move_to_trash(source)


def undo(transaction: Transaction, reason: str) -> NoReturn:
    """Move everything back and stop with an error"""
    problems = transaction.undo()
    for problem in problems:
        click.echo(f"Problem with {problem.path}: {problem.reason}", err=True)
    result = (
        "Some files couldn't be moved back, see above"
        if problems
        else "Everything was moved back"
    )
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
