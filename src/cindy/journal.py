"""Tells what a pull is doing, to the terminal and to a log file"""

import shutil
import sys
import traceback
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import TextIO

import click

from cindy.pull import choose_name, log_name


def is_terminal() -> bool:
    """Tell whether there's someone to watch a progress bar"""
    return sys.stderr.isatty()


class Journal:
    """What happens during a run, with the log file, if there's one, and the problems

    Everything said in the terminal is in the log, too, and so are the details which
    the terminal leaves out. A progress bar stays below the messages.
    """

    def __init__(self, path: Path | None = None, file: TextIO | None = None) -> None:
        """Write to the opened log file at the path, or only to the terminal"""
        self.path = path
        self.problems: list[str] = []
        self._file = file
        self._bar = ""

    def detail(self, message: str) -> None:
        """Write to the log only"""
        if self._file:
            self._file.write(f"{datetime.now().astimezone():%H:%M:%S} {message}\n")

    def say(self, message: str) -> None:
        """Show the message"""
        self._show(message, err=False)

    def warn(self, message: str) -> None:
        """Show the message as an error"""
        self._show(message, err=True)

    def problem(self, message: str) -> None:
        """Show the problem now, and keep it for the summary"""
        self.problems.append(message)
        self.warn(message)

    def progress(self, line: str) -> None:
        """Show or update the progress bar, if there's a terminal"""
        if is_terminal():
            width = shutil.get_terminal_size().columns - 1
            self._wipe()
            self._bar = line[:width]
            self._draw()

    def end_progress(self) -> None:
        """Remove the progress bar"""
        self._wipe()
        self._bar = ""

    def _show(self, message: str, *, err: bool) -> None:
        self.detail(message)
        self._wipe()
        click.echo(message, err=err)
        self._draw()

    def _draw(self) -> None:
        if self._bar:
            click.echo(self._bar, err=True, nl=False)

    def _wipe(self) -> None:
        if self._bar:
            click.echo(f"\r{' ' * len(self._bar)}\r", err=True, nl=False)


@contextmanager
def open_journal(directory: Path) -> Iterator[Journal]:
    """Start a new log in the directory, and note there why the run stopped, if so"""
    names = [path.name for path in directory.iterdir()]
    path = directory / choose_name(log_name(datetime.now().astimezone()), names)
    # Never overwrites, and each line is there even after a crash
    with path.open("x", encoding="utf-8", errors="backslashreplace", buffering=1) as f:
        journal = Journal(path, f)
        try:
            yield journal
        except click.ClickException as e:
            journal.detail(f"Error: {e.format_message()}")
            raise
        except BaseException as e:
            journal.detail("".join(traceback.format_exception(e)))
            raise
        finally:
            journal.end_progress()
