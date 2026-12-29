import unicodedata
from pathlib import Path

import pytest

from cindy.merge import Entry, MergePlan, State, number_path, plan_merge
from cindy.plan import Move

SOURCE = Path("from/x.jpg")
TARGET = Path("to/x.jpg")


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
