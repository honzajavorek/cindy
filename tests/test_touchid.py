import subprocess
import sys

import pytest

from cindy import touchid
from cindy.touchid import NotConfirmedError, confirm


def test_confirmed(monkeypatch: pytest.MonkeyPatch) -> None:
    # The reason is passed as an argument
    monkeypatch.setattr(
        touchid, "COMMAND", ("sh", "-c", '[ "$0" = why ] && echo confirmed')
    )

    confirm("why")


@pytest.mark.parametrize(
    ("script", "message"),
    [
        ("echo Canceled by user.", "Canceled by user."),
        ("echo confirmed; echo crashed >&2; exit 1", "crashed"),
        ("exit 0", "no answer"),
    ],
)
def test_not_confirmed(
    script: str, message: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(touchid, "COMMAND", ("sh", "-c", script))

    with pytest.raises(NotConfirmedError, match=message):
        confirm("why")


@pytest.mark.skipif(sys.platform != "darwin", reason="needs macOS")
def test_swift_script_compiles() -> None:
    subprocess.run(["swiftc", "-typecheck", str(touchid.SCRIPT)], check=True)  # noqa: S603, S607
