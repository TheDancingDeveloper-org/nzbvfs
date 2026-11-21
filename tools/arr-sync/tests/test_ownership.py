from __future__ import annotations

import copy
import logging
from typing import Any

import pytest

from arr_sync.metrics import Metrics
from arr_sync.ownership import (
    CycleResult,
    EpisodeAction,
    PlanningError,
    episode_file_count,
    plan_cycle,
    series_key,
)
from helpers import build_syncer, load

LOGGER_NAME = "arr_sync.ownership"
TAGS = [
    {"id": 1, "label": "owner:disk"},
    {"id": 2, "label": "owner:nzb"},
    {"id": 3, "label": "tv"},
]

# The TVDB ids and tag ids the fixtures were recorded with. The two instances
# number their series independently, so Breaking Bad is disk id 1 and nzb id 4:
# the same series only because the TVDB id matches.
TVDB = {
    "shared": 81189,
    "expanse": 280619,
    "fringe": 82066,
    "dark": 334824,
    "severance": 371980,
    "foundation": 366972,
    "silo": 403245,
}
TAG_OWNER_DISK = 1
TAG_OWNER_NZB = 2
TAG_TV = 3
DISK_SHARED_ID = 1
NZB_SHARED_ID = 4

# Episode ids in the recorded episode fixtures. Breaking Bad S01E01 and S01E03
# have a disk file; S01E04 has none; S01E02 is unmonitored on disk.
DISK_E01, DISK_E02, DISK_E03, DISK_E04 = 101, 102, 103, 104
NZB_E01, NZB_E02, NZB_E03, NZB_E04, NZB_E05 = 401, 402, 403, 404, 405


def _series(
    series_id: int,
    tvdb_id: int | None,
    tags: list[int],
    *,
    monitored: bool = True,
    title: str | None = None,
) -> dict[str, Any]:
    item: dict[str, Any] = {
        "id": series_id,
        "title": title or f"Show {series_id}",
        "monitored": monitored,
        "tags": tags,
        "statistics": {"episodeFileCount": 1},
    }
    if tvdb_id is not None:
        item["tvdbId"] = tvdb_id
    return item


def _episode(
    episode_id: int,
    season: int,
    number: int,
    *,
    monitored: bool,
    has_file: bool = False,
    series_id: int = 1,
) -> dict[str, Any]:
    return {
        "id": episode_id,
        "seriesId": series_id,
        "seasonNumber": season,
        "episodeNumber": number,
        "title": f"E{number}",
        "monitored": monitored,
        "hasFile": has_file,
        "episodeFileId": 0,
    }


def _by_id(items: list[dict[str, Any]]) -> dict[int, dict[str, Any]]:
    return {int(item["id"]): item for item in items}


def _episode_writes(transport) -> list:
    return [
        call
        for call in transport.writes
        if call.method == "PUT" and call.path.split("/api/v3/")[-1].startswith("episode/")
    ]


def test_dry_run_default_writes_nothing_and_plans_per_episode(
    config, make_pair, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=LOGGER_NAME)
    disk, nzb, transport = make_pair()
    disk_before = copy.deepcopy(disk.series + disk.episodes)
    nzb_before = copy.deepcopy(nzb.series + nzb.episodes)
    metrics = Metrics()

    result = build_syncer(
        config,
        transport,
        apply=False,
        metrics=metrics,
        logger=logging.getLogger(LOGGER_NAME),
    ).run_cycle()

    assert transport.writes == []
    assert disk.series + disk.episodes == disk_before
    assert nzb.series + nzb.episodes == nzb_before
    assert metrics.get("shared_series_total", pair="sonarr") == 1
    messages = [record.getMessage() for record in caplog.records]
    shared_lines = [line for line in messages if line.startswith("shared ")]
    assert len(shared_lines) == 1
    assert f"key=tvdb:{TVDB['shared']}" in shared_lines[0]
    assert "disk_files=3" in shared_lines[0]
    assert "nzb_files=0" in shared_lines[0]
    planned = [line for line in messages if line.startswith("dry-run planned episode ")]
    assert len(planned) == 3
    assert any("S01E04" in line and "owner=nzb unmonitor=disk" in line for line in planned)
    assert any("S01E01" in line and "owner=disk unmonitor=nzb" in line for line in planned)
    assert result == CycleResult(shared=1, actions=7, tagged=0, episodes_resolved=0)


def test_apply_resolves_each_double_monitored_episode_once(config, make_pair) -> None:
    disk, nzb, transport = make_pair()
    metrics = Metrics()

    result = build_syncer(
        config,
        transport,
        apply=True,
        metrics=metrics,
        logger=logging.getLogger(LOGGER_NAME),
    ).run_cycle()

    disk_episodes = _by_id(disk.episodes)
    nzb_episodes = _by_id(nzb.episodes)

    # Disk has a file for S01E01 and S01E03, so the nzb copies are unmonitored.
    assert nzb_episodes[NZB_E01]["monitored"] is False
    assert nzb_episodes[NZB_E03]["monitored"] is False
    # Disk has no file for S01E04, so the disk copy is unmonitored instead.
    assert disk_episodes[DISK_E04]["monitored"] is False
    assert nzb_episodes[NZB_E04]["monitored"] is True
    # Only one instance monitors each episode afterwards.
    for disk_id, nzb_id in ((DISK_E01, NZB_E01), (DISK_E03, NZB_E03), (DISK_E04, NZB_E04)):
        assert disk_episodes[disk_id]["monitored"] != nzb_episodes[nzb_id]["monitored"]
    # Episodes that were not monitored on both sides are left alone.
    assert disk_episodes[DISK_E02]["monitored"] is False
    assert nzb_episodes[NZB_E02]["monitored"] is True
    assert nzb_episodes[NZB_E05]["monitored"] is False

    assert result == CycleResult(shared=1, actions=7, tagged=4, episodes_resolved=3)
    assert metrics.get("episodes_resolved_total", pair="sonarr", side="nzb") == 2
    assert metrics.get("episodes_resolved_total", pair="sonarr", side="disk") == 1
    assert metrics.get("shared_series_total", pair="sonarr") == 1
    assert len(_episode_writes(transport)) == 3


def test_apply_never_deletes_or_updates_the_shared_series(config, make_pair) -> None:
    disk, nzb, transport = make_pair()

    build_syncer(config, transport, apply=True).run_cycle()

    assert not [call for call in transport.writes if call.method == "DELETE"]
    shared_writes = [
        call
        for call in transport.writes
        if (call.host == "sonarr-disk.test" and call.path.endswith(f"/series/{DISK_SHARED_ID}"))
        or (call.host == "sonarr-nzb.test" and call.path.endswith(f"/series/{NZB_SHARED_ID}"))
    ]
    assert shared_writes == []
    disk_series = {item["tvdbId"]: item for item in disk.series}
    nzb_series = {item["tvdbId"]: item for item in nzb.series}
    assert TVDB["shared"] in disk_series
    assert TVDB["shared"] in nzb_series
    # The series tags are where new episodes start; a shared series keeps them.
    assert disk_series[TVDB["shared"]]["tags"] == []
    assert nzb_series[TVDB["shared"]]["tags"] == [TAG_OWNER_NZB]


def test_probe_episode_is_not_resolved(config, make_pair) -> None:
    disk, nzb, transport = make_pair()

    result = build_syncer(
        config,
        transport,
        apply=True,
        probes=frozenset({NZB_E04}),
    ).run_cycle()

    assert result.episodes_resolved == 2
    assert _by_id(nzb.episodes)[NZB_E04]["monitored"] is True
    assert _by_id(disk.episodes)[DISK_E04]["monitored"] is True


def test_applied_episode_update_sends_the_recorded_resource(config, make_pair) -> None:
    """A PUT carries the whole v4 EpisodeResource, not just the monitored flag."""
    _, _, transport = make_pair()
    recorded = {item["id"]: item for item in load("episodes_disk.json")}

    build_syncer(config, transport, apply=True).run_cycle()

    # S01E04 has no disk file, so the disk copy is the one unmonitored.
    update = next(
        call
        for call in _episode_writes(transport)
        if call.host == "sonarr-disk.test" and call.path.endswith(f"/episode/{DISK_E04}")
    )
    expected = dict(recorded[DISK_E04])
    expected["monitored"] = False
    assert update.body == expected
    assert set(recorded[DISK_E04]) <= set(update.body)


def test_second_cycle_after_apply_is_a_no_op(config, make_pair) -> None:
    _, _, transport = make_pair()
    build_syncer(config, transport, apply=True).run_cycle()
    writes_after_first = len(transport.writes)

    second = build_syncer(config, transport, apply=True).run_cycle()

    assert second == CycleResult(shared=1, actions=0, tagged=0, episodes_resolved=0)
    assert len(transport.writes) == writes_after_first


def test_apply_resolves_series_tags_for_one_sided_series(config, make_pair) -> None:
    disk, nzb, transport = make_pair()

    result = build_syncer(config, transport, apply=True).run_cycle()

    disk_series = {item["tvdbId"]: item for item in disk.series}
    nzb_series = {item["tvdbId"]: item for item in nzb.series}
    assert disk_series[TVDB["expanse"]]["tags"] == [TAG_OWNER_DISK]
    assert disk_series[TVDB["fringe"]]["tags"] == [TAG_OWNER_DISK, TAG_TV]
    assert disk_series[TVDB["dark"]]["tags"] == [TAG_OWNER_DISK]
    assert nzb_series[TVDB["severance"]]["tags"] == [TAG_OWNER_NZB, TAG_TV]
    assert nzb_series[TVDB["foundation"]]["tags"] == [TAG_OWNER_NZB]
    assert nzb_series[TVDB["foundation"]]["monitored"] is False
    assert nzb_series[TVDB["silo"]]["tags"] == [TAG_OWNER_NZB]
    assert result.tagged == 4


def test_applied_series_update_sends_the_recorded_resource_unreduced(config, make_pair) -> None:
    """A PUT carries the whole v4 SeriesResource, not just the fields we touch."""
    _, _, transport = make_pair()
    recorded = {item["tvdbId"]: item for item in load("series_disk.json")}

    build_syncer(config, transport, apply=True).run_cycle()

    tag_update = next(
        call
        for call in transport.writes
        if call.method == "PUT"
        and call.host == "sonarr-disk.test"
        and call.path == "/sonarr/api/v3/series/2"
    )
    expected = dict(recorded[TVDB["expanse"]])
    expected["tags"] = [TAG_OWNER_DISK]
    assert tag_update.body == expected
    assert set(recorded[TVDB["expanse"]]) <= set(tag_update.body)
    assert tag_update.body["seasons"] == recorded[TVDB["expanse"]]["seasons"]


def test_missing_owner_tags_are_created_before_use(config, make_pair) -> None:
    bare_tags = [{"id": TAG_TV, "label": "tv"}]
    disk_series = [
        (item | {"tags": [TAG_TV]}) if item["tvdbId"] == TVDB["fringe"] else (item | {"tags": []})
        for item in load("series_disk.json")
    ]
    nzb_series = [
        (item | {"tags": [TAG_TV]})
        if item["tvdbId"] == TVDB["severance"]
        else (item | {"tags": []})
        for item in load("series_nzb.json")
    ]
    disk, nzb, transport = make_pair(
        series_disk=disk_series,
        series_nzb=nzb_series,
        tags_disk=bare_tags,
        tags_nzb=bare_tags,
    )

    build_syncer(config, transport, apply=True).run_cycle()

    posts = [
        call for call in transport.writes if call.method == "POST" and call.path.endswith("/tag")
    ]
    assert len(posts) == 2
    assert {call.body["label"] for call in posts} == {"owner:disk", "owner:nzb"}
    disk_series = {item["tvdbId"]: item for item in disk.series}
    nzb_series = {item["tvdbId"]: item for item in nzb.series}
    new_owner = max(TAG_OWNER_DISK, TAG_OWNER_NZB, TAG_TV) + 1
    assert disk_series[TVDB["expanse"]]["tags"] == [new_owner]
    assert disk_series[TVDB["fringe"]]["tags"] == [TAG_TV, new_owner]
    assert nzb_series[TVDB["severance"]]["tags"] == [TAG_TV, new_owner]
    assert nzb_series[TVDB["foundation"]]["tags"] == [new_owner]


def test_dry_run_does_not_create_missing_tags(config, make_pair) -> None:
    bare_tags = [{"id": TAG_TV, "label": "tv"}]
    _, _, transport = make_pair(tags_disk=bare_tags, tags_nzb=bare_tags)

    build_syncer(config, transport, apply=False).run_cycle()

    assert transport.writes == []


def test_shared_series_count_and_log_line_are_per_series(config, make_pair, caplog) -> None:
    caplog.set_level(logging.INFO, logger=LOGGER_NAME)
    disk = [_series(1, 5001, []), _series(2, 5002, [])]
    nzb = [_series(10, 5001, []), _series(11, 5002, [])]
    _, _, transport = make_pair(
        series_disk=disk,
        series_nzb=nzb,
        tags_disk=TAGS,
        tags_nzb=TAGS,
        episodes_disk=[],
        episodes_nzb=[],
    )
    metrics = Metrics()

    result = build_syncer(
        config,
        transport,
        apply=False,
        metrics=metrics,
        logger=logging.getLogger(LOGGER_NAME),
    ).run_cycle()

    assert result.shared == 2
    assert metrics.get("shared_series_total", pair="sonarr") == 2
    shared_lines = [
        record.getMessage()
        for record in caplog.records
        if record.getMessage().startswith("shared ")
    ]
    assert len(shared_lines) == 2
    assert sum("key=tvdb:5001" in line for line in shared_lines) == 1
    assert sum("key=tvdb:5002" in line for line in shared_lines) == 1


def test_planning_rejects_a_duplicate_identity() -> None:
    with pytest.raises(PlanningError, match="tvdb:5001"):
        plan_cycle(
            [_series(1, 5001, []), _series(2, 5001, [])],
            [],
            TAGS,
            TAGS,
            tag_disk="owner:disk",
            tag_nzb="owner:nzb",
        )


def test_planning_rejects_a_duplicate_episode_number() -> None:
    with pytest.raises(PlanningError, match="S01E01 twice"):
        plan_cycle(
            [_series(1, 5001, [])],
            [_series(2, 5001, [])],
            TAGS,
            TAGS,
            tag_disk="owner:disk",
            tag_nzb="owner:nzb",
            episodes={
                "tvdb:5001": (
                    [_episode(1, 1, 1, monitored=True), _episode(2, 1, 1, monitored=True)],
                    [],
                )
            },
        )


def test_series_key_falls_back_to_slug_then_local_id() -> None:
    assert series_key({"id": 1, "tvdbId": 9, "titleSlug": "show"}) == "tvdb:9"
    assert series_key({"id": 1, "tvdbId": 0, "titleSlug": "show"}) == "slug:show"
    assert series_key({"id": 1}) == "id:1"


def test_episode_file_count_reads_statistics_then_top_level() -> None:
    assert episode_file_count({"statistics": {"episodeFileCount": 4}}) == 4
    assert episode_file_count({"episodeFileCount": 3}) == 3
    assert episode_file_count({"statistics": {"episodeFileCount": "4"}}) == 0


def test_already_owned_pair_produces_no_actions() -> None:
    plan = plan_cycle(
        [_series(1, 5001, [1])],
        [_series(2, 5002, [2])],
        TAGS,
        TAGS,
        tag_disk="owner:disk",
        tag_nzb="owner:nzb",
    )
    assert plan.shared == ()
    assert plan.actions == ()
    assert plan.episode_actions == ()


def test_a_shared_series_keeps_its_tags_and_is_not_deleted_in_the_plan() -> None:
    plan = plan_cycle(
        [_series(1, 5001, [])],
        [_series(2, 5001, [TAG_OWNER_NZB])],
        TAGS,
        TAGS,
        tag_disk="owner:disk",
        tag_nzb="owner:nzb",
    )
    assert [shared.key for shared in plan.shared] == ["tvdb:5001"]
    assert plan.actions == ()


def test_episode_monitored_on_one_side_only_is_left_alone() -> None:
    plan = plan_cycle(
        [_series(1, 5001, [])],
        [_series(2, 5001, [])],
        TAGS,
        TAGS,
        tag_disk="owner:disk",
        tag_nzb="owner:nzb",
        episodes={
            "tvdb:5001": (
                [_episode(1, 1, 1, monitored=False, has_file=True)],
                [_episode(2, 1, 1, monitored=True)],
            )
        },
    )
    assert plan.episode_actions == ()


def test_double_monitored_episode_goes_to_disk_when_disk_has_no_file() -> None:
    plan = plan_cycle(
        [_series(1, 5001, [])],
        [_series(2, 5001, [])],
        TAGS,
        TAGS,
        tag_disk="owner:disk",
        tag_nzb="owner:nzb",
        episodes={
            "tvdb:5001": (
                [_episode(1, 1, 1, monitored=True, has_file=False)],
                [_episode(2, 1, 1, monitored=True)],
            )
        },
    )
    assert plan.episode_actions == (
        EpisodeAction(
            side="disk",
            owner="nzb",
            key="tvdb:5001",
            title="Show 1",
            season=1,
            episode=1,
            resource=_episode(1, 1, 1, monitored=True, has_file=False),
        ),
    )


def test_shared_series_without_episode_data_plans_no_episode_actions() -> None:
    plan = plan_cycle(
        [_series(1, 5001, [])],
        [_series(2, 5001, [])],
        TAGS,
        TAGS,
        tag_disk="owner:disk",
        tag_nzb="owner:nzb",
    )
    assert len(plan.shared) == 1
    assert plan.episode_actions == ()


def test_fixture_files_are_the_recorded_shapes() -> None:
    assert {item["tvdbId"] for item in load("series_disk.json")} == {
        TVDB["shared"],
        TVDB["expanse"],
        TVDB["fringe"],
        TVDB["dark"],
    }
    assert {item["tvdbId"] for item in load("series_nzb.json")} == {
        TVDB["shared"],
        TVDB["severance"],
        TVDB["foundation"],
        TVDB["silo"],
    }
