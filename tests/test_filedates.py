import os
from datetime import UTC, datetime
from pathlib import Path

import pytest

from cindy.filedates import set_dates


def test_sets_both_dates(tmp_path: Path) -> None:
    path = tmp_path / "x"
    path.touch()
    taken = datetime(2001, 2, 3, 4, 5, 6, 500_000, tzinfo=UTC)

    set_dates(path, taken)

    info = path.stat()
    assert info.st_birthtime == taken.timestamp()
    assert info.st_mtime == taken.timestamp()


def test_fails_without_the_file(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        set_dates(tmp_path / "x", datetime(2001, 2, 3, tzinfo=UTC))

    assert not os.path.lexists(tmp_path / "x")
