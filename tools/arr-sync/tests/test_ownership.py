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
    {"id": 10, "label": "tv"},
]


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
    assert "key=tvdb:411001" in conflict_lines[0]
    assert "disk_files=20" in conflict_lines[0]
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
    assert disk_series[411001]["tags"] == [1]
    assert 411001 not in nzb_series

    nzb_conflict_calls = [
        call
        for call in transport.calls
        if call.host == "sonarr-nzb.test" and call.path.endswith("/api/v3/series/91")
    ]
    assert [call.method for call in nzb_conflict_calls] == ["PUT", "DELETE"]
    assert nzb_conflict_calls[0].body["monitored"] is False
    assert nzb_conflict_calls[1].query == {"deleteFiles": ["false"]}

    assert disk_series[411002]["tags"] == [1]
    assert disk_series[411003]["tags"] == [1, 10]
    assert disk_series[411004]["tags"] == [1]
    assert nzb_series[411005]["tags"] == [2, 10]
    assert nzb_series[411006]["tags"] == [2]
    assert nzb_series[411006]["monitored"] is False
    assert nzb_series[411007]["tags"] == [2]

    assert metrics.get("conflicts_total", pair="sonarr") == 1
    assert metrics.get("series_removed_total", pair="sonarr", side="nzb") == 1
    assert metrics.get("series_tagged_total", pair="sonarr", side="disk") == 3
    assert metrics.get("series_tagged_total", pair="sonarr", side="nzb") == 2
    assert metrics.get("series_unmonitored_total", pair="sonarr", side="nzb") == 1


def test_second_cycle_after_apply_is_a_no_op(config, make_pair) -> None:
    _, _, transport = make_pair()
    build_syncer(config, transport, apply=True).run_cycle()
    writes_after_first = len(transport.writes)

    second = build_syncer(config, transport, apply=True).run_cycle()

    assert second == CycleResult(conflicts=0, actions=0, tagged=0, removed=0)
    assert len(transport.writes) == writes_after_first


def test_missing_owner_tags_are_created_before_use(config, make_pair) -> None:
    bare_tags = [{"id": 10, "label": "tv"}]
    disk_series = [item | {"tags": []} for item in load("series_disk.json")]
    disk_series[2]["tags"] = [10]
    nzb_series = [item | {"tags": []} for item in load("series_nzb.json")]
    nzb_series[1]["tags"] = [10]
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
    assert disk_series[411001]["tags"] == [11]
    assert disk_series[411002]["tags"] == [11]
    assert disk_series[411003]["tags"] == [10, 11]
    assert nzb_series[411005]["tags"] == [10, 11]
    assert nzb_series[411006]["tags"] == [11]


def test_dry_run_does_not_create_missing_tags(config, make_pair) -> None:
    bare_tags = [{"id": 10, "label": "tv"}]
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
        411001,
        411002,
        411003,
        411004,
    }
    assert {item["tvdbId"] for item in load("series_nzb.json")} == {
        411001,
        411005,
        411006,
        411007,
    }
