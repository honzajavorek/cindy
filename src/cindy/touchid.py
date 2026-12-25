"""Asks the user to confirm something with Touch ID"""

import subprocess
from pathlib import Path

SCRIPT = Path(__file__).with_name("touchid.swift")

COMMAND = ("swift", str(SCRIPT))


class NotConfirmedError(Exception):
    """The user didn't confirm, or it wasn't possible to ask"""


def confirm(reason: str) -> None:
    """Show the Touch ID prompt, raise an error unless the user confirms it"""
    result = subprocess.run(  # noqa: S603
        [*COMMAND, reason], capture_output=True, check=False, encoding="utf-8"
    )
    answer = result.stdout.strip()
    if result.returncode != 0 or answer != "confirmed":
        raise NotConfirmedError(result.stderr.strip() or answer or "no answer")
