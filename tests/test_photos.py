import subprocess
from pathlib import Path

import cindy

SCRIPT = Path(cindy.__file__).with_name("photos.swift")


def test_swift_script_compiles() -> None:
    subprocess.run(["swiftc", "-typecheck", str(SCRIPT)], check=True)  # noqa: S603, S607
