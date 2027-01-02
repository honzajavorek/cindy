from pathlib import Path

import pytest

from cindy import packages
from cindy.packages import find_packages


def test_finds_packages(tmp_path: Path) -> None:
    app = tmp_path / "Trip.app"
    app.mkdir()
    domain = tmp_path / "example.com"
    domain.mkdir()
    plain = tmp_path / "plain"
    plain.mkdir()
    rtfd = tmp_path / "Výlet.rtfd"
    rtfd.mkdir()

    assert find_packages([app, domain, plain, rtfd]) == {app, rtfd}


def test_no_directories_starts_no_process(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(packages, "COMMAND", ("sh", "-c", "echo broken >&2; exit 1"))

    assert find_packages([]) == set()


def test_raises_when_macos_cannot_tell(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(packages, "COMMAND", ("sh", "-c", "echo broken >&2; exit 1"))

    with pytest.raises(OSError, match="broken"):
        find_packages([tmp_path])
