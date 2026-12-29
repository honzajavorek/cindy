import unicodedata
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import cast

import pytest

from cindy.pull import (
    Download,
    Item,
    Problem,
    Progress,
    Resource,
    ResourceKind,
    choose_name,
    count_items,
    describe,
    find_cutoff,
    find_present,
    find_trashable,
    find_versions,
    format_duration,
    format_progress,
    format_size,
    is_dated_as,
    is_log_name,
    is_temporary_name,
    keep_bursts_whole,
    log_name,
    measure_progress,
    plan_downloads,
    plan_items,
    sort_oldest_first,
    temporary_name,
)

NOW = datetime(2031, 5, 20, 12, 0, tzinfo=UTC)

PHOTO = Resource(0, ResourceKind.PHOTO, "IMG_1234.HEIC", 1000)
VIDEO = Resource(0, ResourceKind.VIDEO, "IMG_2345.MOV", 2000)


def item(
    *resources: Resource,
    item_id: str = "A1",
    days_old: float = 1,
    burst: str | None = None,
    slow_motion: bool = False,
) -> Item:
    taken = NOW - timedelta(days=days_old)
    return Item(item_id, taken, taken, resources or (PHOTO,), burst, slow_motion)


def resource(
    kind: int, name: str = "x.bin", size: int | None = 10, index: int = 1
) -> Resource:
    return Resource(index, kind, name, size)


def test_find_cutoff_is_so_many_days_before_now() -> None:
    assert find_cutoff(NOW, 30) == datetime(2031, 4, 20, 12, 0, tzinfo=UTC)


def test_sort_oldest_first() -> None:
    newest = item(item_id="newest", days_old=1)
    oldest = item(item_id="oldest", days_old=20)

    assert sort_oldest_first([newest, oldest]) == (oldest, newest)


@pytest.mark.parametrize(
    "resources",
    [
        (PHOTO,),
        (VIDEO,),
        (PHOTO, resource(ResourceKind.AUDIO, "IMG_1234.M4A")),
        (PHOTO, resource(ResourceKind.ALTERNATE_PHOTO, "IMG_1234.DNG")),
        (PHOTO, resource(ResourceKind.PAIRED_VIDEO, "IMG_1234.MOV")),
    ],
)
def test_plan_downloads_originals_under_their_names(
    resources: tuple[Resource, ...],
) -> None:
    photo = item(*resources)

    assert plan_downloads(photo) == tuple(
        Download(photo, each, each.name, cast("int", each.size)) for each in resources
    )


def test_plan_downloads_names_edited_versions_after_the_originals() -> None:
    # A different stem shows which original the edited video is named after
    originals = (PHOTO, resource(ResourceKind.PAIRED_VIDEO, "IMG_5678.MOV"))
    edited = (
        resource(ResourceKind.FULL_SIZE_PHOTO, "FullSizeRender.jpeg", index=2),
        resource(ResourceKind.FULL_SIZE_PAIRED_VIDEO, "FullSizeRender.mov", index=3),
    )

    downloads = plan_downloads(item(*originals, *edited))

    assert isinstance(downloads, tuple)
    assert [download.name for download in downloads] == [
        "IMG_1234.HEIC",
        "IMG_5678.MOV",
        "IMG_1234 (edited).jpeg",
        "IMG_5678 (edited).mov",
    ]


def test_plan_downloads_names_an_edited_video_after_the_original() -> None:
    edited = resource(ResourceKind.FULL_SIZE_VIDEO, "FullSizeRender.mov")

    downloads = plan_downloads(item(VIDEO, edited))

    assert isinstance(downloads, tuple)
    assert downloads[1].name == "IMG_2345 (edited).mov"


def test_plan_downloads_marks_files_of_a_burst() -> None:
    edited = resource(ResourceKind.FULL_SIZE_PHOTO, "FullSizeRender.heic")

    downloads = plan_downloads(item(PHOTO, edited, burst="X"))

    assert isinstance(downloads, tuple)
    assert [download.name for download in downloads] == [
        "IMG_1234 (burst).HEIC",
        "IMG_1234 (burst) (edited).heic",
    ]


@pytest.mark.parametrize(
    "kind",
    [
        ResourceKind.ADJUSTMENT_DATA,
        ResourceKind.ADJUSTMENT_DATA_ENVELOPE,
        ResourceKind.ADJUSTMENT_BASE_PHOTO,
        ResourceKind.ADJUSTMENT_BASE_PAIRED_VIDEO,
        ResourceKind.ADJUSTMENT_BASE_VIDEO,
    ],
)
def test_plan_downloads_leaves_out_adjustments(kind: ResourceKind) -> None:
    # Its name and size don't matter, it isn't downloaded
    edited = resource(ResourceKind.FULL_SIZE_PHOTO, "x.jpeg", index=2)
    photo = item(PHOTO, resource(kind, "", None), edited)

    downloads = plan_downloads(photo)

    assert isinstance(downloads, tuple)
    assert [download.resource for download in downloads] == [PHOTO, edited]


@pytest.mark.parametrize(
    "kind",
    [
        ResourceKind.ADJUSTMENT_DATA,
        ResourceKind.ADJUSTMENT_DATA_ENVELOPE,
        ResourceKind.ADJUSTMENT_BASE_PHOTO,
        ResourceKind.ADJUSTMENT_BASE_PAIRED_VIDEO,
        ResourceKind.ADJUSTMENT_BASE_VIDEO,
    ],
)
def test_plan_downloads_problem_with_adjustments_without_edited_version(
    kind: ResourceKind,
) -> None:
    photo = item(PHOTO, resource(kind))

    assert plan_downloads(photo) == Problem(
        photo, "adjusted, but without the edited version"
    )


ADJUSTMENTS = resource(ResourceKind.ADJUSTMENT_DATA, "Adjustments.plist")


def test_plan_downloads_renders_unedited_slow_motion() -> None:
    video = item(VIDEO, ADJUSTMENTS, slow_motion=True)

    # The size of the rendering isn't known, the original's one is an estimate
    assert plan_downloads(video) == (
        Download(video, VIDEO, "IMG_2345.MOV", 2000),
        Download(video, VIDEO, "IMG_2345 (edited).MOV", 2000, rendered=True),
    )


def test_plan_downloads_takes_the_edited_version_of_slow_motion() -> None:
    edited = resource(ResourceKind.FULL_SIZE_VIDEO, "FullSizeRender.mov", index=2)
    video = item(VIDEO, ADJUSTMENTS, edited, slow_motion=True)

    downloads = plan_downloads(video)

    assert isinstance(downloads, tuple)
    assert [(each.resource, each.rendered) for each in downloads] == [
        (VIDEO, False),
        (edited, False),
    ]


def test_plan_downloads_slow_motion_without_adjustments_is_just_the_video() -> None:
    video = item(VIDEO, slow_motion=True)

    assert plan_downloads(video) == (Download(video, VIDEO, VIDEO.name, 2000),)


@pytest.mark.parametrize(
    "resources",
    [
        (PHOTO, ADJUSTMENTS),
        (VIDEO, ADJUSTMENTS, resource(ResourceKind.ADJUSTMENT_BASE_VIDEO, index=2)),
        (VIDEO, resource(ResourceKind.ADJUSTMENT_BASE_VIDEO)),
    ],
)
def test_plan_downloads_problem_with_other_adjusted_slow_motion(
    resources: tuple[Resource, ...],
) -> None:
    video = item(*resources, slow_motion=True)

    assert plan_downloads(video) == Problem(
        video, "adjusted, but without the edited version"
    )


def test_plan_downloads_problem_with_slow_motion_of_unknown_size() -> None:
    video = item(replace(VIDEO, size=None), ADJUSTMENTS, slow_motion=True)

    assert plan_downloads(video) == Problem(video, "unknown or zero size")


@pytest.mark.parametrize(
    ("size", "seconds_off", "expected"),
    [(1, 0, True), (1, 1.9, True), (1, -1.9, True), (1, 2, False), (0, 0, False)],
)
def test_is_dated_as(size: int, seconds_off: float, *, expected: bool) -> None:
    modified = NOW.timestamp() + seconds_off

    assert is_dated_as(size, modified, NOW) is expected


def test_kinds_have_the_values_of_photokit() -> None:
    assert {kind.name: kind.value for kind in ResourceKind} == {
        "PHOTO": 1,
        "VIDEO": 2,
        "AUDIO": 3,
        "ALTERNATE_PHOTO": 4,
        "FULL_SIZE_PHOTO": 5,
        "FULL_SIZE_VIDEO": 6,
        "ADJUSTMENT_DATA": 7,
        "ADJUSTMENT_BASE_PHOTO": 8,
        "PAIRED_VIDEO": 9,
        "FULL_SIZE_PAIRED_VIDEO": 10,
        "ADJUSTMENT_BASE_PAIRED_VIDEO": 11,
        "ADJUSTMENT_BASE_VIDEO": 12,
        "ADJUSTMENT_DATA_ENVELOPE": 16,
        "PHOTO_PROXY": 19,
    }


@pytest.mark.parametrize(
    ("resources", "reason"),
    [
        ((PHOTO, resource(ResourceKind.PHOTO_PROXY)), "unknown kind of file 19"),
        ((PHOTO, resource(999)), "unknown kind of file 999"),
        ((), "no photo or video"),
        ((resource(ResourceKind.AUDIO),), "no photo or video"),
        ((resource(ResourceKind.ADJUSTMENT_DATA),), "no photo or video"),
        ((replace(PHOTO, size=None),), "unknown or zero size"),
        ((replace(PHOTO, size=0),), "unknown or zero size"),
        ((replace(PHOTO, name=""),), "unusable name ''"),
        ((replace(PHOTO, name=".IMG.HEIC"),), "unusable name '.IMG.HEIC'"),
        ((replace(PHOTO, name="a/IMG.HEIC"),), "unusable name 'a/IMG.HEIC'"),
        (
            (PHOTO, resource(ResourceKind.FULL_SIZE_PHOTO, "a/x.jpeg")),
            "unusable name 'a/x.jpeg'",
        ),
        (
            (PHOTO, resource(ResourceKind.FULL_SIZE_PHOTO, "FullSizeRender")),
            "no extension of the edited version 'FullSizeRender'",
        ),
        (
            (VIDEO, resource(ResourceKind.FULL_SIZE_PHOTO, "x.jpeg")),
            "no single original of the edited version 'x.jpeg'",
        ),
        (
            (PHOTO, resource(ResourceKind.FULL_SIZE_PAIRED_VIDEO, "x.mov")),
            "no single original of the edited version 'x.mov'",
        ),
        (
            (
                PHOTO,
                replace(PHOTO, index=1, name="IMG_9999.HEIC"),
                resource(ResourceKind.FULL_SIZE_PHOTO, "x.jpeg", index=2),
            ),
            "no single original of the edited version 'x.jpeg'",
        ),
    ],
)
def test_plan_downloads_problems(resources: tuple[Resource, ...], reason: str) -> None:
    photo = replace(item(), resources=resources)

    assert plan_downloads(photo) == Problem(photo, reason)


@pytest.mark.parametrize(
    ("name", "taken", "expected"),
    [
        ("IMG.HEIC", set(), "IMG.HEIC"),
        ("IMG.HEIC", {"IMG.JPG"}, "IMG.HEIC"),
        ("IMG.HEIC", {"IMG.HEIC"}, "IMG (2).HEIC"),
        ("IMG.HEIC", {"img.heic", "IMG (2).heic"}, "IMG (3).HEIC"),
        (
            "ž.jpg",
            {unicodedata.normalize("NFD", "Ž.JPG")},
            "ž (2).jpg",
        ),
        # Where macOS keeps metadata on some disks, it would be overwritten
        ("IMG.HEIC", {"._IMG.HEIC"}, "IMG (2).HEIC"),
    ],
)
def test_choose_name(name: str, taken: set[str], expected: str) -> None:
    assert choose_name(name, taken) == expected


def test_choose_name_accepts_names_which_can_be_read_only_once() -> None:
    assert choose_name("x.jpg", iter(["x (2).jpg", "x.jpg"])) == "x (3).jpg"


def test_find_trashable_returns_unchanged_items() -> None:
    first = item(item_id="first")
    second = item(VIDEO, item_id="second")
    another = item(item_id="another")

    assert find_trashable([first, second], [another, second, first]) == (
        first,
        second,
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"id": "B2"},
        {"changed": NOW},
        {"taken": NOW},
        {"resources": ()},
        {"resources": (PHOTO, resource(ResourceKind.FULL_SIZE_PHOTO))},
        {"resources": (replace(PHOTO, size=1001),)},
        {"resources": (replace(PHOTO, name="IMG_9999.HEIC"),)},
        {"burst": "X"},
        {"slow_motion": True},
    ],
)
def test_find_trashable_leaves_out_changed_and_missing_items(
    changes: dict[str, object],
) -> None:
    done = item()
    current = replace(done, **changes)  # type: ignore[arg-type]

    assert find_trashable([done], [current]) == ()


def test_keep_bursts_whole_lets_through_singles_and_complete_bursts() -> None:
    single = item(item_id="single")
    first = item(item_id="first", burst="X")
    second = item(item_id="second", burst="X")
    another = item(item_id="another")

    assert keep_bursts_whole(
        [single, first, second], [another, single, first, second]
    ) == ((single, first, second), ())


def test_keep_bursts_whole_keeps_a_burst_with_a_shot_which_is_not_ready() -> None:
    first = item(item_id="first", burst="X")
    second = item(item_id="second", burst="X")
    missing = item(item_id="missing", burst="X")
    complete = item(item_id="complete", burst="Y")

    assert keep_bursts_whole(
        [first, complete, second], [first, second, missing, complete]
    ) == ((complete,), (first,))


def test_temporary_name_is_recognized() -> None:
    name = temporary_name("0123456789abcdef0123456789abcdef")

    # Without a dot, or iCloud Drive would hide the file
    assert name == "cindy-pull-0123456789abcdef0123456789abcdef.part"
    assert is_temporary_name(name)
    # As earlier versions named them
    assert is_temporary_name(f".{name}")


@pytest.mark.parametrize(
    "name",
    [
        "IMG_1234.HEIC",
        ".cindy-pull-.part",
        ".cindy-pull-0123.part",
        ".cindy-pull-0123456789abcdef0123456789abcdef.part.jpg",
        "._cindy-pull-0123456789abcdef0123456789abcdef.part",
        "..cindy-pull-0123456789abcdef0123456789abcdef.part",
        "cindy-pull-0123456789ABCDEF0123456789ABCDEF.part",
    ],
)
def test_other_names_are_not_temporary(name: str) -> None:
    assert not is_temporary_name(name)


def test_find_versions_returns_the_name_and_its_numbered_ones() -> None:
    nfd = unicodedata.normalize("NFD", "Ž (12).JPG")
    taken = [
        "ž.jpg",
        nfd,
        "ž (2).jpg",
        "ž (x).jpg",
        "ž (2).heic",
        "ž2.jpg",
        "._ž.jpg",
    ]

    assert find_versions("ž.jpg", taken) == ("ž.jpg", nfd, "ž (2).jpg")


def test_find_versions_takes_the_name_literally() -> None:
    taken = ["a.b (2).jpg", "axb (2).jpg"]

    assert find_versions("a.b.jpg", taken) == ("a.b (2).jpg",)


def test_describe_item_by_its_photo_and_date() -> None:
    edited = resource(ResourceKind.ADJUSTMENT_DATA, "Adjustments.plist", index=0)
    photo = item(edited, PHOTO)
    taken = f"{photo.taken.astimezone():%Y-%m-%d %H:%M}"

    assert describe(photo) == f"IMG_1234.HEIC from {taken}"


def test_describe_item_without_photo_by_its_id() -> None:
    nothing = replace(item(), resources=())

    assert describe(nothing).startswith("A1 from ")


@pytest.mark.parametrize(
    ("number", "expected"), [(0, "0 items"), (1, "1 item"), (2, "2 items")]
)
def test_count_items(number: int, expected: str) -> None:
    assert count_items(number) == expected


@pytest.mark.parametrize(
    ("size", "expected"),
    [
        (0, "0.0 MB"),
        (1_250_000, "1.2 MB"),
        (999_900_000, "999.9 MB"),
        (1_500_000_000, "1.5 GB"),
    ],
)
def test_format_size(size: int, expected: str) -> None:
    assert format_size(size) == expected


def test_plan_items_separates_problems() -> None:
    good = item(item_id="good")
    bad = item(resource(ResourceKind.PHOTO_PROXY), PHOTO, item_id="bad")

    assert plan_items([bad, good]) == (
        ((Download(good, PHOTO, PHOTO.name, 1000),),),
        (Problem(bad, "unknown kind of file 19"),),
    )


def test_log_name() -> None:
    name = log_name(datetime(2031, 4, 2, 9, 5, 7, tzinfo=UTC))

    assert name == "cindy-pull 2031-04-02 at 09.05.07.log"
    assert is_log_name(name)
    assert is_log_name("cindy-pull 2031-04-02 at 09.05.07 (2).log")


@pytest.mark.parametrize(
    "name",
    [
        "cindy-pull.log",
        "cindy-pull 2031-04-02 at 09.05.07.txt",
        "my cindy-pull 2031-04-02 at 09.05.07.log",
    ],
)
def test_not_a_log_name(name: str) -> None:
    assert not is_log_name(name)


def test_measure_progress() -> None:
    plans, _ = plan_items(
        [
            item(Resource(0, 1, "a.heic", 10), Resource(1, 9, "a.mov", 20)),
            item(Resource(0, 1, "b.heic", 70)),
        ]
    )

    assert measure_progress(plans, set()) == Progress(0, 3, 0, 2, 0, 100)
    assert measure_progress(plans, {0}) == Progress(1, 3, 0, 2, 10, 100)
    assert measure_progress(plans, {0, 1}) == Progress(2, 3, 1, 2, 30, 100)
    assert measure_progress(plans, {0, 1, 2}) == Progress(3, 3, 2, 2, 100, 100)
    # The last one done first, being there already
    assert measure_progress(plans, {2}, {2}) == Progress(1, 3, 1, 2, 70, 100, 70)


def test_format_progress() -> None:
    progress = Progress(2, 3, 1, 2, 250_000_000, 1_000_000_000)

    assert format_progress(progress, 60) == (
        "[#####...............]  25%, about 3 min left, "
        "250.0 MB of 1.0 GB, 2/3 files, 1/2 items"
    )


def test_format_progress_estimates_without_the_skipped() -> None:
    progress = Progress(2, 3, 1, 2, 500, 1000, skipped_bytes=250)

    assert "about 2 min left" in format_progress(progress, 60)
    skipped_only = Progress(1, 3, 1, 2, 250, 1000, skipped_bytes=250)
    assert format_progress(skipped_only, 60).endswith("1/2 items")


def test_format_progress_of_a_large_library_keeps_the_estimate_in_80_columns() -> None:
    progress = Progress(1, 123_456, 1, 100_000, 10**9, 2_000 * 10**9)

    assert "about 33 h 19 min left" in format_progress(progress, 60)[:79]


def test_format_progress_at_the_start() -> None:
    assert format_progress(Progress(0, 1, 0, 1, 0, 5), 0).endswith("0/1 items")


def test_format_progress_of_nothing() -> None:
    assert "100%" in format_progress(Progress(0, 0, 0, 0, 0, 0), 0)


@pytest.mark.parametrize(
    ("seconds", "text"),
    [
        (0, "less than a minute"),
        (59, "less than a minute"),
        (61, "about 2 min"),
        (3600, "about 1 h 0 min"),
        (7300, "about 2 h 2 min"),
    ],
)
def test_format_duration(seconds: float, text: str) -> None:
    assert format_duration(seconds) == text


def plan(*items: Item) -> list[Download]:
    plans, _ = plan_items(items)
    return [download for each in plans for download in each]


PRESENT = (NOW - timedelta(days=1)).timestamp()


@pytest.mark.parametrize(
    ("name", "size", "modified"),
    [
        ("IMG_1234.HEIC", 1000, PRESENT),
        ("img_1234 (3).heic", 1000, PRESENT + 1.9),
    ],
)
def test_find_present(name: str, size: int, modified: float) -> None:
    assert find_present(plan(item()), {name: (size, modified)}) == {0: name}


@pytest.mark.parametrize(
    ("name", "size", "modified"),
    [
        ("IMG_9999.HEIC", 1000, PRESENT),
        ("IMG_1234.HEIC", 999, PRESENT),
        ("IMG_1234.HEIC", 1000, PRESENT + 2),
        ("IMG_1234.HEIC", 1000, PRESENT - 2),
    ],
)
def test_find_present_not(name: str, size: int, modified: float) -> None:
    assert find_present(plan(item()), {name: (size, modified)}) == {}


def test_find_present_does_not_give_one_file_to_two() -> None:
    downloads = plan(item(item_id="A"), item(item_id="B"))

    assert find_present(downloads, {"IMG_1234.HEIC": (1000, PRESENT)}) == {}
    # Nor two of them, as it isn't known which is which
    files = dict.fromkeys(("IMG_1234.HEIC", "IMG_1234 (2).HEIC"), (1000, PRESENT))
    assert find_present(downloads, files) == {}


def test_find_present_gives_each_its_own() -> None:
    downloads = plan(item(item_id="A"), item(item_id="B", days_old=2))
    files = {
        "IMG_1234.HEIC": (1000, PRESENT - 86400),
        "IMG_1234 (2).HEIC": (1000, PRESENT),
    }

    assert find_present(downloads, files) == {
        0: "IMG_1234 (2).HEIC",
        1: "IMG_1234.HEIC",
    }


def test_find_present_rendering_of_any_size() -> None:
    video = item(
        VIDEO,
        resource(ResourceKind.ADJUSTMENT_DATA, "Adjustments.plist"),
        slow_motion=True,
    )
    files = {"IMG_2345 (edited).MOV": (5, PRESENT)}

    assert find_present(plan(video), files) == {1: "IMG_2345 (edited).MOV"}
    assert find_present(plan(video), {"IMG_2345 (edited).MOV": (0, PRESENT)}) == {}
