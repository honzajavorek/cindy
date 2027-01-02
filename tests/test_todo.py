from pathlib import Path

import pytest

from cindy.todo import File, Match, candidates, index_files, summary


def test_metadata_requires_matching_size_and_name() -> None:
    source = File(Path("A (burst) (edited) (2).JPG"), 10, offloaded=False)
    collection = [
        File(Path("nested/a (edited).jpg"), 10, offloaded=True),
        File(Path("a.jpg"), 10, offloaded=True),
        File(Path("a (edited).jpg"), 11, offloaded=True),
        File(Path("a (trip) (edited).jpg"), 10, offloaded=True),
        File(Path("a (edited).png"), 10, offloaded=True),
    ]
    index = index_files(collection)
    assert index == {
        10: [*collection[:2], *collection[3:]],
        11: [collection[2]],
    }
    assert candidates(source, collection, compare_bytes=False) == [
        Match(Path("nested/a (edited).jpg"), by_bytes=False)
    ]


@pytest.mark.parametrize(
    ("source_name", "remote_name"),
    [
        ("Café (3).jpg", "CAFE\u0301.JPG"),
        ("a.jpg", "a (BURST) (12).JPG"),
        ("a (edited).jpg", "a (burst) (edited) (2).jpg"),
        ("x.jpg", "x (2) (2).jpg"),
        ("x (burst) (edited) (3) (4).jpg", "x (edited).jpg"),
    ],
)
def test_metadata_ignores_numbering_and_burst_on_either_side(
    source_name: str, remote_name: str
) -> None:
    source = File(Path(source_name), 10, offloaded=False)
    remote = File(Path(remote_name), 10, offloaded=True)
    assert candidates(source, [remote], compare_bytes=False) == [
        Match(remote.path, by_bytes=False)
    ]


def test_local_bytes_first_without_metadata_retry() -> None:
    source = File(Path("a.jpg"), 10, offloaded=False)
    remote = File(Path("remote/a.jpg"), 10, offloaded=True)
    renamed = File(Path("local/b.jpg"), 10, offloaded=False)
    same_name = File(Path("local/a.jpg"), 10, offloaded=False)
    assert candidates(source, [remote, renamed, same_name], compare_bytes=False) == [
        Match(renamed.path, by_bytes=True),
        Match(same_name.path, by_bytes=True),
        Match(remote.path, by_bytes=False),
    ]


def test_forced_bytes_include_renamed_remote_files_of_same_size() -> None:
    source = File(Path("a.jpg"), 10, offloaded=False)
    remote = File(Path("b.jpg"), 10, offloaded=True)
    local = File(Path("c.jpg"), 10, offloaded=False)
    larger = File(Path("a.jpg"), 11, offloaded=True)
    assert candidates(source, [remote, local, larger], compare_bytes=True) == [
        Match(local.path, by_bytes=True),
        Match(remote.path, by_bytes=True),
    ]


def test_offloaded_source_matches_local_copy_by_metadata() -> None:
    source = File(Path("a.jpg"), 10, offloaded=True)
    local = File(Path("x/a.jpg"), 10, offloaded=False)
    other = File(Path("b.jpg"), 10, offloaded=False)
    assert candidates(source, [local, other], compare_bytes=False) == [
        Match(Path("x/a.jpg"), by_bytes=False)
    ]
    assert candidates(source, [local, other], compare_bytes=True) == [
        Match(Path("x/a.jpg"), by_bytes=True),
        Match(Path("b.jpg"), by_bytes=True),
    ]


def test_empty_collection() -> None:
    assert index_files([]) == {}
    source = File(Path("a.jpg"), 0, offloaded=False)
    assert candidates(source, [], compare_bytes=False) == []


def test_summary() -> None:
    local = Match(Path("a.jpg"), by_bytes=True)
    remote = Match(Path("b.jpg"), by_bytes=False)
    assert summary([]) == "Done: 0 files\nTodo: 0 files"
    assert summary([local]) == "Done: 1 file (1 by bytes)\nTodo: 0 files"
    assert summary([remote]) == "Done: 1 file (1 by metadata)\nTodo: 0 files"
    assert summary([local, remote, None]) == (
        "Done: 2 files (1 by bytes, 1 by metadata)\nTodo: 1 file"
    )
