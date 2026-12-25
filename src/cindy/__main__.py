"""Command line interface"""

import os
from collections.abc import Iterable
from pathlib import Path

import click

from cindy.exiftool import read_metadata
from cindy.plan import Move, Problem, plan_moves


@click.command()
@click.argument(
    "images_dir", type=click.Path(exists=True, path_type=Path), default=Path.cwd
)
def main(images_dir: Path) -> None:
    """Move photos and videos in IMAGES_DIR to directories by the date they were taken

    Screenshots, audio and other files go to directories of their own. Works in the
    current directory by default. If there's a problem with any of the files, nothing
    is moved.
    """
    files, skipped = list_files(images_dir)
    click.echo(f"Reading {len(files)} files in {images_dir}")
    plan = plan_moves(read_metadata(files))

    for skip in (*skipped, *plan.skipped):
        click.echo(f"Skipping {skip.path}: {skip.reason}")

    failures = (*plan.failures, *find_conflicts(plan.moves))
    if failures:
        for failure in failures:
            click.echo(f"Problem with {failure.path}: {failure.reason}", err=True)
        raise click.ClickException("Nothing was moved")

    for count, move in enumerate(plan.moves):
        click.echo(f"Moving {move.source} to {move.target}, using {move.reason}")
        try:
            move.target.parent.mkdir(exist_ok=True)
            move.source.rename(move.target)
        except OSError as e:
            raise click.ClickException(
                f"{e}. Moved {count} of {len(plan.moves)} files, run again for the rest"
            ) from e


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
            conflicts.append(Problem(move.source, f"{directory} is not a directory"))
        elif not os.access(directory, os.W_OK | os.X_OK):
            conflicts.append(Problem(move.source, f"{directory} is not writable"))
        elif os.path.lexists(move.target):
            conflicts.append(Problem(move.source, f"{move.target} already exists"))
    return conflicts


if __name__ == "__main__":
    main()
