import unicodedata
from pathlib import Path

import pytest

from cindy.merge import (
    Entry,
    Found,
    Kind,
    MergePlan,
    State,
    decide,
    number_path,
    plan_merge,
)
from cindy.plan import Move

SOURCE = Path("from/x.jpg")
TARGET = Path("to/x.jpg")


@pytest.mark.parametrize(
    ("found", "expected"),
    [
        (Found(Kind.FILE, Kind.NOTHING), State.MISSING),
        (Found(Kind.DIRECTORY, Kind.NOTHING), State.MISSING),
        (Found(Kind.OTHER, Kind.NOTHING), State.MISSING),
        (Found(Kind.DIRECTORY, Kind.DIRECTORY), State.NESTED),
        (Found(Kind.DIRECTORY, Kind.DIRECTORY, locked=True), State.NESTED),
        (Found(Kind.FILE, Kind.FILE, same=True), State.IDENTICAL),
        (Found(Kind.FILE, Kind.FILE, same=True, locked=True), State.IDENTICAL),
        (Found(Kind.FILE, Kind.FILE), State.DIFFERENT),
        (Found(Kind.FILE, Kind.FILE, unread=True), State.UNKNOWN),
    ],
)
def test_decide(found: Found, expected: State) -> None:
    assert decide(found) is expected


@pytest.mark.parametrize(
    ("found", "expected"),
    [
        (Found(Kind.LINK, Kind.NOTHING), "a link"),
        (Found(Kind.FILE, Kind.NOTHING, impostor=True), "named like a file where"),
        (Found(Kind.FILE, Kind.FILE, impostor=True, same=True), "named like a file"),
        (Found(Kind.DIRECTORY, Kind.DIRECTORY, impostor=True), "named like a file"),
        (Found(Kind.LINK, Kind.LINK), "a link"),
        (Found(Kind.FILE, Kind.LINK), "a link"),
        (Found(Kind.FILE, Kind.DIRECTORY), "not the same kind"),
        (Found(Kind.DIRECTORY, Kind.FILE), "not the same kind"),
        (Found(Kind.OTHER, Kind.OTHER), "not the same kind"),
        (Found(Kind.FILE, Kind.NOTHING, orphan=True), "the target has its ._ file"),
        (Found(Kind.FILE, Kind.NOTHING, locked=True), "locked"),
        (Found(Kind.FILE, Kind.FILE, locked=True), "locked"),
    ],
)
def test_decide_explains_problems(found: Found, expected: str) -> None:
    decision = decide(found)

    assert isinstance(decision, str)
    assert decision.startswith(expected)


def test_missing_file_moves_under_the_same_name() -> None:
    plan = plan_merge([Entry(SOURCE, TARGET, State.MISSING)])

    assert plan == MergePlan((Move(SOURCE, TARGET, "the same name"),), ())


def test_identical_file_is_a_duplicate() -> None:
    plan = plan_merge([Entry(SOURCE, TARGET, State.IDENTICAL)])

    assert plan == MergePlan((), (SOURCE,))


def test_different_file_gets_a_number() -> None:
    siblings = frozenset({"x.jpg"})

    plan = plan_merge([Entry(SOURCE, TARGET, State.DIFFERENT, siblings)])

    reason = "a new name, x.jpg is a different file"
    assert plan == MergePlan((Move(SOURCE, Path("to/x (2).jpg"), reason),), ())


@pytest.mark.parametrize(
    ("name", "taken", "expected"),
    [
        ("x.jpg", {"x.jpg"}, "x (2).jpg"),
        ("x.jpg", {"x.jpg", "x (2).jpg", "x (3).jpg"}, "x (4).jpg"),
        ("x.jpg", {"x.jpg", "x (3).jpg"}, "x (2).jpg"),
        ("x.jpg", {"X.JPG", "X (2).JPG"}, "x (3).jpg"),
        ("ž.jpg", {unicodedata.normalize("NFD", "ž (2).jpg")}, "ž (3).jpg"),
        ("x (2).jpg", {"x.jpg", "x (2).jpg"}, "x (2) (2).jpg"),
        ("x", {"x"}, "x (2)"),
        ("x.jpg", {"x.jpg", "._x (2).jpg"}, "x (3).jpg"),
        (".hidden", {".hidden"}, ".hidden (2)"),
    ],
)
def test_number_path(name: str, taken: set[str], expected: str) -> None:
    assert number_path(Path("to") / name, taken) == Path("to") / expected
