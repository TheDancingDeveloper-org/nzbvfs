"""Fail back to the legacy sonarr-disk (WI-4508): the three triggers and the write gate.

The world is test_swap's: S01E01 has an nzb file, S01E02 is monitored and missing.
"""

from __future__ import annotations

from typing import Any

import pytest

from arr_sync.config import Config
from arr_sync.health import Member, parse_snapshot
from arr_sync.metrics import Metrics
from arr_sync.state import DONE, SwapStore
from test_swap import (
    HOUR,
    SEV_KEY,
    SEV_PATH,
    T0,
    World,
    iso,
    make_world,
    run_cycle,
    sent,
)

EPISODE_2 = 502


def failed(record_id: int, hours_ago: float) -> dict[str, Any]:
    return {
        "id": record_id,
        "episodeId": EPISODE_2,
        "eventType": "downloadFailed",
        "date": iso(T0 - hours_ago * HOUR),
    }


def grabbed(record_id: int, hours_ago: float) -> dict[str, Any]:
    return {
        "id": record_id,
        "episodeId": EPISODE_2,
        "eventType": "grabbed",
        "date": iso(T0 - hours_ago * HOUR),
        "sourceTitle": "Severance.S01E02.1080p-GRP",
    }


def world_with(tmp_path: Any, history: list[dict[str, Any]], **kwargs: Any) -> World:
    world = make_world(tmp_path, members=kwargs.pop("members", []), **kwargs)
    world.nzb.history.extend(history)
    return world


def disk_episode(world: World, number: int) -> dict[str, Any]:
    return next(item for item in world.disk.episodes if item["episodeNumber"] == number)


def nzb_episode(world: World, episode_id: int) -> dict[str, Any]:
    return next(item for item in world.nzb.episodes if item["id"] == episode_id)


def row(world: World, number: int) -> Any:
    store = SwapStore(world.db, writable=False)
    try:
        return store.get(SEV_KEY, 1, number)
    finally:
        store.close()


def assert_failed_back(world: World, number: int, episode_id: int, reason: str) -> None:
    assert disk_episode(world, number)["monitored"] is True
    assert nzb_episode(world, episode_id)["monitored"] is False
    assert len(sent(world, "sonarr-disk.test", "POST", "/command")) == 1
    found = row(world, number)
    assert found.state == DONE
    assert found.outcome == "failed_back"
    assert found.reason == reason


def test_two_failed_grabs_fail_the_episode_back(tmp_path: Any) -> None:
    world = world_with(tmp_path, [failed(1, 3), failed(2, 1)])
    metrics = Metrics()
    run_cycle(world, metrics=metrics)

    assert_failed_back(world, 2, EPISODE_2, "failed_grabs")
    assert metrics.get("episodes_failed_back_total", reason="failed_grabs") == 1
    assert 'reason="failed_grabs"' in metrics.render()


def test_one_failed_grab_is_still_retried_on_nzb(tmp_path: Any) -> None:
    world = world_with(tmp_path, [failed(1, 1)])
    run_cycle(world)

    assert sent(world, "sonarr-disk.test", "POST") == []
    assert nzb_episode(world, EPISODE_2)["monitored"] is True
    assert row(world, 2) is None


def test_failure_threshold_is_configurable(tmp_path: Any) -> None:
    config = Config.from_env(
        {
            "SONARR_DISK_URL": "http://d.test",
            "SONARR_DISK_API_KEY": "k",
            "SONARR_NZB_URL": "http://n.test",
            "SONARR_NZB_API_KEY": "k",
            "ARR_SYNC_FALLBACK_FAILURES": "3",
            "ARR_SYNC_FALLBACK_NO_RELEASE_HOURS": "48",
        }
    )
    assert (config.fallback_failures, config.fallback_no_release_hours) == (3, 48)
    defaults = Config.from_env(
        {
            "SONARR_DISK_URL": "http://d.test",
            "SONARR_DISK_API_KEY": "k",
            "SONARR_NZB_URL": "http://n.test",
            "SONARR_NZB_API_KEY": "k",
        }
    )
    assert (defaults.fallback_failures, defaults.fallback_no_release_hours) == (2, 24)


def test_no_further_release_within_t_hours_fails_back(tmp_path: Any) -> None:
    world = world_with(tmp_path, [grabbed(1, 30), failed(2, 25)])
    metrics = Metrics()
    run_cycle(world, metrics=metrics)

    assert_failed_back(world, 2, EPISODE_2, "no_release")
    assert metrics.get("episodes_failed_back_total", reason="no_release") == 1


@pytest.mark.parametrize(
    "history",
    [
        # Failed 23 hours ago: Sonarr may still find another release.
        [failed(1, 23)],
        # A newer release was grabbed after the failure.
        [failed(1, 25), grabbed(2, 24)],
    ],
)
def test_no_release_trigger_waits_while_a_retry_is_possible(
    tmp_path: Any, history: list[dict[str, Any]]
) -> None:
    world = world_with(tmp_path, history)
    run_cycle(world)

    assert sent(world, "sonarr-disk.test", "POST") == []
    assert row(world, 2) is None


@pytest.mark.parametrize("state", ["unrecoverable", "degraded"])
def test_auditor_unrecoverable_member_fails_back(tmp_path: Any, state: str) -> None:
    member = {
        "path": SEV_PATH,
        "state": state,
        "confirmed": True,
        "beyond_repair": True,
        "checked_at": iso(T0),
        "release": "Severance.S01E01.1080p-GRP",
    }
    world = world_with(tmp_path, [], members=[member])
    metrics = Metrics()
    run_cycle(world, metrics=metrics)

    assert_failed_back(world, 1, 501, "auditor_unrecoverable")
    assert metrics.get("episodes_failed_back_total", reason="auditor_unrecoverable") == 1
    # A later cycle does not repeat it.
    run_cycle(world)
    assert len(sent(world, "sonarr-disk.test", "POST", "/command")) == 1


def test_degraded_without_beyond_repair_is_not_unrecoverable(tmp_path: Any) -> None:
    member = {"path": SEV_PATH, "state": "degraded", "confirmed": True, "checked_at": iso(T0)}
    world = world_with(tmp_path, [], members=[member])
    run_cycle(world)

    assert sent(world, "sonarr-disk.test", "POST") == []
    assert row(world, 1) is None


def test_member_flag_parsing() -> None:
    snapshot = parse_snapshot(
        {
            "tripped": False,
            "members": [
                {"path": "/a", "state": "unrecoverable"},
                {"path": "/b", "state": "degraded", "beyond_repair": True},
                {"path": "/c", "state": "degraded"},
            ],
        }
    )
    assert [m.path for m in snapshot.unrecoverable_members()] == ["/a", "/b"]
    assert isinstance(snapshot.get("/a"), Member)


@pytest.mark.parametrize("trigger", ["failures", "no_release", "auditor"])
@pytest.mark.parametrize(("apply", "disk_writes"), [(True, False), (False, True), (False, False)])
def test_no_disk_writes_unless_applied_and_allowed(
    tmp_path: Any, trigger: str, apply: bool, disk_writes: bool
) -> None:
    history = {
        "failures": [failed(1, 3), failed(2, 1)],
        "no_release": [failed(1, 30)],
        "auditor": [],
    }[trigger]
    members = (
        [{"path": SEV_PATH, "state": "unrecoverable", "confirmed": True, "checked_at": iso(T0)}]
        if trigger == "auditor"
        else []
    )
    world = world_with(tmp_path, history, members=members)
    metrics = Metrics()
    run_cycle(world, apply=apply, disk_writes=disk_writes, metrics=metrics)

    assert [c for c in world.transport.calls if c.host == "sonarr-disk.test"] == []
    assert world.transport.writes == []
    assert metrics.get("episodes_failed_back_total", reason="failed_grabs") == 0
    assert row(world, 1) is None
    assert row(world, 2) is None


def test_flag_off_logs_the_plan(tmp_path: Any, caplog: pytest.LogCaptureFixture) -> None:
    world = world_with(tmp_path, [failed(1, 3), failed(2, 1)])
    with caplog.at_level("INFO"):
        run_cycle(world, disk_writes=False)

    assert any(
        "would fail back to sonarr-disk reason=failed_grabs" in message
        for message in caplog.messages
    )
