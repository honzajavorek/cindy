"""Command line interface"""

import os
from collections.abc import Iterable
from pathlib import Path

import click

from cindy.exiftool import read_metadata
from cindy.places import ALLOWED_DIRS, PHOTOS_WORD, is_allowed
from cindy.plan import Move, Problem, plan_moves
from cindy.touchid import NotConfirmedError, confirm


@click.command()
@click.argument(
    "images_dir", type=click.Path(exists=True, path_type=Path), default=Path.cwd
)
@click.option(
    "-f",
    "--force",
    is_flag=True,
    help="Sort a directory which isn't allowed, after confirming it with Touch ID.",
)
def main(images_dir: Path, *, force: bool) -> None:
    """Move photos and videos in IMAGES_DIR to directories by the date they were taken

    Screenshots, screen recordings, memes, audio and other files go to directories of
    their own, and so do empty or damaged files of any kind. Works in the current
    directory by default. If there's any other problem, e.g. a file can't be read,
    nothing is moved.

    Refuses to work outside of directories meant for photos, unless forced.
    """
    check_place(images_dir, force=force)

    files, skipped = list_files(images_dir)
    click.echo(f"Reading {len(files)} files in {images_dir.resolve()}")
    plan = plan_moves(read_metadata(files))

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
            move.target.parent.mkdir(exist_ok=True)
            move.source.rename(move.target)
        except OSError as e:
            raise click.ClickException(
                f"{e}. Moved {count} of {len(plan.moves)} files, run again for the rest"
            ) from e


def check_place(directory: Path, *, force: bool) -> None:
    """Stop unless the directory is allowed, or the user confirms it"""
    directory = directory.resolve()
    allowed_dirs = [allowed.resolve() for allowed in ALLOWED_DIRS]
    if is_allowed(directory, allowed_dirs):
        return
    if not force:
        raise click.ClickException(
            f"Refusing to sort {directory}. It must be inside "
            f"{', '.join(map(str, ALLOWED_DIRS))}, or a directory in its path "
            f'must have "{PHOTOS_WORD}" in the name (upper or lower case). '
            "Use --force to sort it anyway, you'll have to confirm it with Touch ID"
        )
    try:
        confirm(f"sort all files in {directory}")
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
        directory = move.target.parent
        if not os.path.lexists(directory):
            continue
        if not directory.is_dir():
            conflicts.append(
                Problem(move.source, f"{directory.name} is not a directory")
            )
        elif not os.access(directory, os.W_OK | os.X_OK):
            conflicts.append(Problem(move.source, f"{directory.name} is not writable"))
        elif os.path.lexists(move.target):
            target = f"{directory.name}/{move.target.name}"
            conflicts.append(Problem(move.source, f"{target} already exists"))
    return conflicts


if __name__ == "__main__":
    main()
