from __future__ import annotations

import copy
import logging
from typing import Any

import pytest

from arr_sync.metrics import Metrics
from arr_sync.ownership import (
    CycleResult,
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
# number their series independently, so the conflict below is one show at disk
# id 1 and nzb id 4 - the same series only because the TVDB id matches.
TVDB = {
    "conflict": 81189,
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


def test_dry_run_default_writes_nothing_and_logs_one_conflict(
    config, make_pair, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger=LOGGER_NAME)
    disk, nzb, transport = make_pair()
    disk_before = copy.deepcopy(disk.series)
    nzb_before = copy.deepcopy(nzb.series)
    metrics = Metrics()

    result = build_syncer(
        config,
        transport,
        apply=False,
        metrics=metrics,
        logger=logging.getLogger(LOGGER_NAME),
    ).run_cycle()

    assert transport.writes == []
    assert disk.series == disk_before
    assert nzb.series == nzb_before
    assert metrics.get("conflicts_total", pair="sonarr") == 1
    conflict_lines = [
        record.getMessage()
        for record in caplog.records
        if record.getMessage().startswith("conflict ")
    ]
    assert len(conflict_lines) == 1
    assert f"key=tvdb:{TVDB['conflict']}" in conflict_lines[0]
    assert "disk_files=3" in conflict_lines[0]
    assert "nzb_files=0" in conflict_lines[0]
    assert "deleteFiles=false" in conflict_lines[0]
    assert result == CycleResult(conflicts=1, actions=7, tagged=0, removed=0)


def test_apply_resolves_conflict_with_disk_winning(config, make_pair) -> None:
    disk, nzb, transport = make_pair()
    metrics = Metrics()

    result = build_syncer(
        config,
        transport,
        apply=True,
        metrics=metrics,
        logger=logging.getLogger(LOGGER_NAME),
    ).run_cycle()

    disk_series = {item["tvdbId"]: item for item in disk.series}
    nzb_series = {item["tvdbId"]: item for item in nzb.series}

    assert result == CycleResult(conflicts=1, actions=7, tagged=5, removed=1)
    assert disk_series[TVDB["conflict"]]["tags"] == [TAG_OWNER_DISK]
    assert TVDB["conflict"] not in nzb_series

    nzb_conflict_calls = [
        call
        for call in transport.calls
        if call.host == "sonarr-nzb.test" and call.path.endswith("/api/v3/series/4")
    ]
    assert [call.method for call in nzb_conflict_calls] == ["PUT", "DELETE"]
    assert nzb_conflict_calls[0].body["monitored"] is False
    assert nzb_conflict_calls[1].query == {"deleteFiles": ["false"]}

    assert disk_series[TVDB["expanse"]]["tags"] == [TAG_OWNER_DISK]
    assert disk_series[TVDB["fringe"]]["tags"] == [TAG_OWNER_DISK, TAG_TV]
    assert disk_series[TVDB["dark"]]["tags"] == [TAG_OWNER_DISK]
    assert nzb_series[TVDB["severance"]]["tags"] == [TAG_OWNER_NZB, TAG_TV]
    assert nzb_series[TVDB["foundation"]]["tags"] == [TAG_OWNER_NZB]
    assert nzb_series[TVDB["foundation"]]["monitored"] is False
    assert nzb_series[TVDB["silo"]]["tags"] == [TAG_OWNER_NZB]

    assert metrics.get("conflicts_total", pair="sonarr") == 1
    assert metrics.get("series_removed_total", pair="sonarr", side="nzb") == 1
    assert metrics.get("series_tagged_total", pair="sonarr", side="disk") == 3
    assert metrics.get("series_tagged_total", pair="sonarr", side="nzb") == 2
    assert metrics.get("series_unmonitored_total", pair="sonarr", side="nzb") == 1


def test_applied_update_sends_the_recorded_resource_unreduced(config, make_pair) -> None:
    """A PUT carries the whole v4 SeriesResource, not just the fields we touch."""
    disk, _, transport = make_pair()
    recorded = {item["tvdbId"]: item for item in load("series_disk.json")}

    build_syncer(config, transport, apply=True).run_cycle()

    tag_update = next(
        call
        for call in transport.writes
        if call.method == "PUT"
        and call.host == "sonarr-disk.test"
        and call.path == "/sonarr/api/v3/series/1"
    )
    expected = dict(recorded[TVDB["conflict"]])
    expected["tags"] = [TAG_OWNER_DISK]
    assert tag_update.body == expected
    assert set(recorded[TVDB["conflict"]]) <= set(tag_update.body)
    assert tag_update.body["statistics"]["episodeFileCount"] == 3
    assert tag_update.body["seasons"] == recorded[TVDB["conflict"]]["seasons"]
    assert disk.series[0]["tags"] == [TAG_OWNER_DISK]


def test_second_cycle_after_apply_is_a_no_op(config, make_pair) -> None:
    _, _, transport = make_pair()
    build_syncer(config, transport, apply=True).run_cycle()
    writes_after_first = len(transport.writes)

    second = build_syncer(config, transport, apply=True).run_cycle()

    assert second == CycleResult(conflicts=0, actions=0, tagged=0, removed=0)
    assert len(transport.writes) == writes_after_first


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

    posts = [call for call in transport.writes if call.method == "POST"]
    assert len(posts) == 2
    assert {call.body["label"] for call in posts} == {"owner:disk", "owner:nzb"}
    disk_series = {item["tvdbId"]: item for item in disk.series}
    nzb_series = {item["tvdbId"]: item for item in nzb.series}
    new_owner = max(TAG_OWNER_DISK, TAG_OWNER_NZB, TAG_TV) + 1
    assert disk_series[TVDB["conflict"]]["tags"] == [new_owner]
    assert disk_series[TVDB["expanse"]]["tags"] == [new_owner]
    assert disk_series[TVDB["fringe"]]["tags"] == [TAG_TV, new_owner]
    assert nzb_series[TVDB["severance"]]["tags"] == [TAG_TV, new_owner]
    assert nzb_series[TVDB["foundation"]]["tags"] == [new_owner]


def test_dry_run_does_not_create_missing_tags(config, make_pair) -> None:
    bare_tags = [{"id": TAG_TV, "label": "tv"}]
    _, _, transport = make_pair(tags_disk=bare_tags, tags_nzb=bare_tags)

    build_syncer(config, transport, apply=False).run_cycle()

    assert transport.writes == []


def test_counter_and_log_line_are_per_conflict(config, make_pair, caplog) -> None:
    caplog.set_level(logging.INFO, logger=LOGGER_NAME)
    disk = [_series(1, 5001, []), _series(2, 5002, [])]
    nzb = [_series(10, 5001, []), _series(11, 5002, [])]
    _, _, transport = make_pair(series_disk=disk, series_nzb=nzb, tags_disk=TAGS, tags_nzb=TAGS)
    metrics = Metrics()

    result = build_syncer(
        config,
        transport,
        apply=False,
        metrics=metrics,
        logger=logging.getLogger(LOGGER_NAME),
    ).run_cycle()

    assert result.conflicts == 2
    assert metrics.get("conflicts_total", pair="sonarr") == 2
    conflict_lines = [
        record.getMessage()
        for record in caplog.records
        if record.getMessage().startswith("conflict ")
    ]
    assert len(conflict_lines) == 2
    assert sum("key=tvdb:5001" in line for line in conflict_lines) == 1
    assert sum("key=tvdb:5002" in line for line in conflict_lines) == 1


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
    assert plan.conflicts == ()
    assert plan.actions == ()


def test_fixture_files_are_the_recorded_shapes() -> None:
    assert {item["tvdbId"] for item in load("series_disk.json")} == {
        TVDB["conflict"],
        TVDB["expanse"],
        TVDB["fringe"],
        TVDB["dark"],
    }
    assert {item["tvdbId"] for item in load("series_nzb.json")} == {
        TVDB["conflict"],
        TVDB["severance"],
        TVDB["foundation"],
        TVDB["silo"],
    }
