from pathlib import Path

import pytest

from cindy.places import is_allowed

ALLOWED = (Path("/code/cindy"), Path("/tmp"))  # noqa: S108


@pytest.mark.parametrize(
    "directory",
    [
        "/code/cindy",
        "/code/cindy/a/b",
        "/tmp",  # noqa: S108
        "/tmp/a",  # noqa: S108
        "/home/foto",
        "/home/Moje FOTOgrafie/2024/unsorted",
    ],
)
def test_allowed(directory: str) -> None:
    assert is_allowed(Path(directory), ALLOWED)


@pytest.mark.parametrize(
    "directory",
    ["/", "/code", "/code/cindy2", "/home/tmp", "/home/Photos", "/home/fo/to"],
)
def test_not_allowed(directory: str) -> None:
    assert not is_allowed(Path(directory), ALLOWED)
