import os
import subprocess
from pathlib import Path

import pytest

from cindy import quarantine
from cindy.quarantine import CREATOR, parse_output, read_apps

# Made up, in the shape apps write them
SIGNAL = "0083;68cb0f21;Signal;"
TELEGRAM = "0081;67a5d3b8;Telegram;AAAAAAAA-BBBB-CCCC-DDDD-EEEEEEEEEEEE"
FIREFOX = "0181;67a5d3b8;Firefox;aaaaaaaa-bbbb-cccc-dddd-ffffffffffff"


def missing(name: str) -> str:
    return f"xattr: {name}: No such xattr: com.apple.quarantine\n"


def test_parse_output() -> None:
    names = ["a.jpg", "none.jpg", "b: c.jpg", "new\nline.jpg", "d.jpg", "last.jpg"]
    stdout = (
        f"a.jpg: {SIGNAL}\n"
        f"b: c.jpg: {TELEGRAM}\n"
        f"new\nline.jpg: {FIREFOX}\n"
        "d.jpg: 0082;68cb0f21;QuickTime\\x20Player;\n"
    )
    stderr = missing("none.jpg") + missing("last.jpg")

    assert parse_output(stdout, stderr, [Path(name) for name in names]) == {
        Path("a.jpg"): "Signal",
        Path("b: c.jpg"): "Telegram",
        Path("new\nline.jpg"): "Firefox",
        Path("d.jpg"): "QuickTime\\x20Player",
    }


@pytest.mark.parametrize(
    "stdout",
    [
        "a.jpg: \n",
        "a.jpg: Signal\n",
        "a.jpg: 0083;68cb0f21;Signal\n",
        "a.jpg: 0083;68cb0f21;Signal;;\n",
        "a.jpg: 0083;68cb0f21;Si\ngnal;\n",
        f"a.jpg: {SIGNAL}",
        f"a.jpg: {SIGNAL}\nb.jpg: {SIGNAL}\n",
    ],
)
def test_parse_output_rejects_unexpected_values(stdout: str) -> None:
    with pytest.raises(RuntimeError, match="Unexpected"):
        parse_output(stdout, "", [Path("a.jpg")])


@pytest.mark.parametrize("value", ["", "two words", "a.b;c"])
def test_parse_output_accepts_only_bundle_ids_of_creators(value: str) -> None:
    path = Path("a.jpg")

    assert parse_output(
        "a.jpg: org.example.App-1\n", "", [path], attribute=CREATOR
    ) == {path: "org.example.App-1"}
    with pytest.raises(RuntimeError, match="Unexpected"):
        parse_output(f"a.jpg: {value}\n", "", [path], attribute=CREATOR)


@pytest.mark.parametrize(
    "stderr",
    [
        "",
        "xattr: No such file: a.jpg\n",
        "xattr: [Errno 13] Permission denied: 'a.jpg'\n",
        missing("a.jpg") + "something else\n",
    ],
)
def test_parse_output_rejects_other_errors(stderr: str) -> None:
    with pytest.raises(RuntimeError, match="xattr failed"):
        parse_output("", stderr, [Path("a.jpg")])


def fake_xattr(script: str) -> tuple[str, ...]:
    # Arguments before the files are -p, -v, the attribute and --
    return ("sh", "-c", f"shift 4; {script}", "sh")


def test_read_apps_covers_all_batches(monkeypatch: pytest.MonkeyPatch) -> None:
    # Prints nothing for any other split into batches, so read_apps() raises
    echo = f'for f; do printf "%s: {SIGNAL}\\n" "$f"; done'
    script = f'case "$*" in "a b"|c) {echo};; esac'
    monkeypatch.setattr(quarantine, "COMMAND", fake_xattr(script))
    monkeypatch.setattr(quarantine, "BATCH_SIZE", 2)
    paths = [Path("a"), Path("b"), Path("c")]

    assert read_apps(paths) == dict.fromkeys(paths, "Signal")


def test_read_apps_does_not_run_without_files(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(quarantine, "COMMAND", fake_xattr("echo Not expected"))

    assert read_apps([]) == {}


def test_read_apps_ignores_xattr_on_path(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    other = tmp_path / "xattr"
    other.write_text("#!/bin/sh\necho Another program\n")
    other.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
    path = tmp_path / "a.jpg"
    path.touch()

    assert read_apps([path]) == {}


def test_read_apps_with_real_xattr(tmp_path: Path) -> None:
    values = {"-a: b.jpg": SIGNAL, "dvě ž.jpg": TELEGRAM, "none.jpg": None}
    paths = [tmp_path / name for name in values]
    for path, value in zip(paths, values.values(), strict=True):
        path.touch()
        if value:
            subprocess.run(  # noqa: S603
                ["xattr", "-w", "com.apple.quarantine", value, str(path)],  # noqa: S607
                check=True,
            )

    assert read_apps(paths) == {paths[0]: "Signal", paths[1]: "Telegram"}

    with pytest.raises(RuntimeError, match="No such file"):
        read_apps([tmp_path / "missing.jpg"])
