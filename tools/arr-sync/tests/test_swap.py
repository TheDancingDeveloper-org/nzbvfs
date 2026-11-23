"""Usenet to disk swap (WI-4452): T13 (the swap, restarts at each step) and T15 (guards).

The world is one Severance episode: on sonarr-nzb it is unplayable, and sonarr-disk
does not have the series yet. Each cycle builds a fresh SwapCycle over the same sqlite
file, so every cycle is a restart.
"""

from __future__ import annotations

import logging
import os
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any

import pytest

from arr_sync.cli import run
from arr_sync.config import Config, InstanceConfig, NzbvfsConfig
from arr_sync.errors import ApiError, ConfigError
from arr_sync.health import NzbvfsHealthClient
from arr_sync.metrics import Metrics
from arr_sync.sonarr import GatedSonarrClient, SonarrClient
from arr_sync.state import ACTIVE, DONE, SwapStore
from arr_sync.swap import LOCK_SECONDS, REGRAB_WINDOW_SECONDS, SwapCycle, SwapResult
from fakes import Call, FakeArr, FakeHealth, RoutingTransport
from helpers import load

T0 = 1_800_000_000.0
HOUR = 3600
SEV_PATH = "/tv/Severance/Season 01/Severance - S01E01.mkv"
NEW_PATH = "/tv/Severance/Season 01/Severance - S01E01 (2).mkv"
SEV_KEY = "tvdb:371980"
NZB_SERIES = 1
NZB_EPISODE = 501
BAD_FILE = 311
GRAB = 9001

DISK_CFG = InstanceConfig(
    "sonarr-disk", "sonarr", "disk", "http://sonarr-disk.test:8989/sonarr", "disk-key"
)
NZB_CFG = InstanceConfig(
    "sonarr-nzb", "sonarr", "nzb", "http://sonarr-nzb.test:8989/sonarr", "nzb-key"
)
HEALTH_CFG = NzbvfsConfig(base_url="http://nzbvfs.test:8080", api_key="health-key")


def iso(seconds: float) -> str:
    return datetime.fromtimestamp(seconds, UTC).isoformat().replace("+00:00", "Z")


def unplayable(checked_at: float = T0) -> dict[str, Any]:
    return {
        "path": SEV_PATH,
        "state": "unplayable",
        "confirmed": True,
        "checked_at": iso(checked_at),
        "reason": "missing articles exceed PAR2 recovery",
    }


class Clock:
    def __init__(self, now: float) -> None:
        self.t = now

    def __call__(self) -> float:
        return self.t


@dataclass
class World:
    disk: FakeArr
    nzb: FakeArr
    health: FakeHealth
    transport: RoutingTransport
    db: str
    clock: Clock
    max_per_day: int = 20
    crash_at: str | None = None
    crashed: list[str] = field(default_factory=list)


def make_world(
    tmp_path: Any,
    *,
    disk_has_series: bool = False,
    members: list[dict[str, Any]] | None = None,
    tripped: bool = False,
    max_per_day: int = 20,
) -> World:
    severance = next(item for item in load("series_nzb.json") if item["id"] == NZB_SERIES)
    disk_series = load("series_disk.json")
    disk_episodes: list[dict[str, Any]] = []
    if disk_has_series:
        disk_series.append(
            {"id": 9, "tvdbId": 371980, "title": "Severance", "path": "/tv/Severance", "tags": []}
        )
        disk_episodes = [
            _disk_episode(901, 9, 1, 1),
            _disk_episode(902, 9, 1, 2),
        ]
    disk = FakeArr(
        "sonarr-disk.test",
        "disk-key",
        series=disk_series,
        tags=load("tags_disk.json"),
        episodes=disk_episodes,
        lookup=[dict(severance, id=0, path="")],
        root_folders=[{"id": 1, "path": "/tv"}],
        quality_profiles=[{"id": 4, "name": "HD-1080p"}],
        episodes_on_add={
            371980: [
                _disk_episode(0, 0, 1, 1),
                _disk_episode(0, 0, 1, 2),
            ]
        },
    )
    nzb = FakeArr(
        "sonarr-nzb.test",
        "nzb-key",
        series=load("series_nzb.json"),
        tags=load("tags_nzb.json"),
        episodes=[
            {
                "id": NZB_EPISODE,
                "seriesId": NZB_SERIES,
                "tvdbId": 371980,
                "seasonNumber": 1,
                "episodeNumber": 1,
                "episodeFileId": BAD_FILE,
                "hasFile": True,
                "monitored": True,
            },
            {
                "id": 502,
                "seriesId": NZB_SERIES,
                "tvdbId": 371980,
                "seasonNumber": 1,
                "episodeNumber": 2,
                "episodeFileId": 0,
                "hasFile": False,
                "monitored": True,
            },
        ],
        episode_files=[
            {"id": BAD_FILE, "seriesId": NZB_SERIES, "seasonNumber": 1, "path": SEV_PATH}
        ],
        history=[
            {
                "id": GRAB,
                "episodeId": NZB_EPISODE,
                "eventType": "grabbed",
                "date": iso(T0 - 4 * HOUR),
            }
        ],
    )
    assert severance["path"] == "/tv/Severance"
    health = FakeHealth(
        "nzbvfs.test",
        "health-key",
        members=members if members is not None else [unplayable()],
        tripped=tripped,
    )
    transport = RoutingTransport([disk, nzb, health])
    return World(
        disk=disk,
        nzb=nzb,
        health=health,
        transport=transport,
        db=str(tmp_path / "state.sqlite"),
        clock=Clock(T0),
        max_per_day=max_per_day,
    )


def _disk_episode(episode_id: int, series_id: int, season: int, number: int) -> dict[str, Any]:
    return {
        "id": episode_id,
        "seriesId": series_id,
        "tvdbId": 371980,
        "seasonNumber": season,
        "episodeNumber": number,
        "episodeFileId": 0,
        "hasFile": False,
        "monitored": False,
    }


def run_cycle(
    world: World,
    *,
    apply: bool = True,
    disk_writes: bool = True,
    metrics: Metrics | None = None,
) -> SwapResult:
    """One cycle. The disk side goes through the real write gate, as the CLI builds it."""
    store = SwapStore(world.db, writable=apply)
    if world.crash_at is not None and not world.crashed:
        original = store.update
        target = world.crash_at

        def crashing(row: Any, now: float, **fields: Any) -> None:
            if fields.get("step") == target:
                world.crashed.append(target)
                raise RuntimeError(f"simulated crash after step {target}")
            original(row, now, **fields)

        store.update = crashing  # type: ignore[method-assign]
    metrics = metrics or Metrics()
    try:
        cycle = SwapCycle(
            disk=GatedSonarrClient(
                DISK_CFG,
                allow_writes=disk_writes,
                metrics=metrics,
                transport=world.transport,
                timeout=5,
            ),
            nzb=SonarrClient(NZB_CFG, transport=world.transport, timeout=5),
            health=NzbvfsHealthClient(HEALTH_CFG, transport=world.transport, timeout=5),
            store=store,
            metrics=metrics,
            apply=apply,
            max_swaps_per_day=world.max_per_day,
            disk_root_folder=None,
            disk_quality_profile_id=None,
            allow_disk_writes=disk_writes,
            now=world.clock,
        )
        return cycle.run_cycle()
    finally:
        store.close()


def sent(world: World, host: str, method: str, suffix: str = "") -> list[Call]:
    return [
        call
        for call in world.transport.calls
        if call.host == host and call.method == method and call.path.endswith(suffix)
    ]


def row_of(world: World) -> Any:
    store = SwapStore(world.db, writable=False)
    try:
        return store.get(SEV_KEY, 1, 1)
    finally:
        store.close()


def import_on_disk(world: World) -> None:
    """Stand in for Sonarr importing the disk file after the search."""
    for episode in world.disk.episodes:
        if episode["seasonNumber"] == 1 and episode["episodeNumber"] == 1 and episode["monitored"]:
            episode["hasFile"] = True
            episode["episodeFileId"] = 999


def drive(world: World, hours: int = 120) -> None:
    """Hourly cycles, each a restart. A crash is swallowed and the next cycle resumes.

    The disk file is imported two hours after the first disk search is seen.
    """
    first_search: int | None = None
    for hour in range(hours + 1):
        world.clock.t = T0 + hour * HOUR
        if first_search is None and sent(world, "sonarr-disk.test", "POST", "/command"):
            first_search = hour
        if first_search is not None and hour >= first_search + 2:
            import_on_disk(world)
        try:
            run_cycle(world)
        except RuntimeError:
            continue


def assert_settled(world: World, *, series_added: int = 1) -> None:
    """The end state every crash point must reach, with no duplicate Sonarr writes."""
    assert len(sent(world, "sonarr-disk.test", "POST", "/series")) == series_added
    failed = [item for item in world.nzb.history if item["eventType"] == "downloadFailed"]
    assert len(failed) == 1
    assert all(item["id"] != BAD_FILE for item in world.nzb.episode_files)
    disk_episode = next(item for item in world.disk.episodes if item["episodeNumber"] == 1)
    nzb_episode = next(item for item in world.nzb.episodes if item["id"] == NZB_EPISODE)
    assert disk_episode["monitored"] is True
    assert nzb_episode["monitored"] is False
    row = row_of(world)
    assert row is not None
    assert row.state == DONE
    assert row.outcome == "swapped"


# ---- T13: the swap, from re-grab to disk ----------------------------------------


def test_usenet_to_disk_completes_across_a_restart_every_cycle(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    drive(world)

    assert_settled(world)
    store = SwapStore(world.db, writable=False)
    try:
        assert store.locked(SEV_KEY, 1, 1, T0 + 100 * HOUR)
    finally:
        store.close()


def test_re_grab_is_marked_failed_then_waits_for_the_window(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    result = run_cycle(world)

    assert result.started == 1
    assert len(sent(world, "sonarr-nzb.test", "POST", f"/history/failed/{GRAB}")) == 1
    row = row_of(world)
    assert row is not None
    assert row.step == "regrab_wait"
    assert row.state == ACTIVE
    assert sent(world, "sonarr-disk.test", "POST") == []


@pytest.mark.parametrize(
    "crash_at",
    ["regrab_wait", "disk_monitor", "nzb_unmonitor", "disk_search", "disk_wait", "done"],
)
def test_restart_at_each_recorded_step_is_safe(tmp_path: Any, crash_at: str) -> None:
    world = make_world(tmp_path)
    world.crash_at = crash_at
    drive(world)

    assert world.crashed == [crash_at]
    assert_settled(world)


def test_no_replacement_falls_back_to_disk_and_keeps_the_nzb_entry_until_import(
    tmp_path: Any,
) -> None:
    world = make_world(tmp_path)
    run_cycle(world)
    world.clock.t = T0 + REGRAB_WINDOW_SECONDS + 60
    run_cycle(world)

    disk_series = [item for item in world.disk.series if item["tvdbId"] == 371980]
    assert len(disk_series) == 1
    assert disk_series[0]["title"] == "Severance"
    assert len(sent(world, "sonarr-disk.test", "POST", "/series")) == 1
    commands = sent(world, "sonarr-disk.test", "POST", "/command")
    assert commands[-1].body["name"] == "EpisodeSearch"
    nzb_episode = next(item for item in world.nzb.episodes if item["id"] == NZB_EPISODE)
    assert nzb_episode["monitored"] is False
    assert nzb_episode["hasFile"] is True
    assert any(item["id"] == BAD_FILE for item in world.nzb.episode_files)
    row = row_of(world)
    assert row is not None
    assert row.step == "disk_wait"


def test_flag_off_regrabs_then_logs_the_disk_move_and_touches_no_disk(
    tmp_path: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """ARR_SYNC_ALLOW_DISK_WRITES off: the nzb side acts, sonarr-disk is never called."""
    caplog.set_level(logging.INFO, logger="arr_sync.swap")
    world = make_world(tmp_path)
    run_cycle(world, disk_writes=False)
    world.clock.t = T0 + REGRAB_WINDOW_SECONDS + 60
    for _ in range(3):
        run_cycle(world, disk_writes=False)

    assert len(sent(world, "sonarr-nzb.test", "POST", f"/history/failed/{GRAB}")) == 1
    assert [call for call in world.transport.calls if call.host == "sonarr-disk.test"] == []
    # Nothing is unmonitored or deleted on nzb while the disk side cannot take the episode.
    nzb_episode = next(item for item in world.nzb.episodes if item["id"] == NZB_EPISODE)
    assert nzb_episode["monitored"] is True
    assert any(item["id"] == BAD_FILE for item in world.nzb.episode_files)
    assert "would move to disk" in caplog.text
    assert "add series to sonarr-disk" in caplog.text
    row = row_of(world)
    assert row is not None
    assert row.state == ACTIVE
    assert row.step == "regrab_wait"
    # The daily cap is spent only when a disk move actually starts.
    store = SwapStore(world.db, writable=False)
    try:
        assert store.starts_today("to_disk", T0 + REGRAB_WINDOW_SECONDS + 60) == 0
    finally:
        store.close()


def test_disk_series_already_present_is_used_not_added(tmp_path: Any) -> None:
    world = make_world(tmp_path, disk_has_series=True)
    drive(world)

    assert_settled(world, series_added=0)
    assert all(item["id"] == 9 for item in world.disk.series if item["tvdbId"] == 371980)


# ---- healing: a healthy replacement ends the swap without a disk move ----------


def test_healthy_replacement_heals_without_touching_disk(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    run_cycle(world)

    world.nzb.episode_files.append(
        {"id": 312, "seriesId": NZB_SERIES, "seasonNumber": 1, "path": NEW_PATH}
    )
    next(item for item in world.nzb.episodes if item["id"] == NZB_EPISODE).update(episodeFileId=312)
    world.health.members = [
        unplayable(),
        {
            "path": NEW_PATH,
            "state": "healthy",
            "confirmed": False,
            "checked_at": iso(T0 + 2 * HOUR),
        },
    ]
    world.clock.t = T0 + 3 * HOUR
    run_cycle(world)

    row = row_of(world)
    assert row is not None
    assert (row.state, row.outcome) == (DONE, "healed")
    assert sent(world, "sonarr-disk.test", "POST") == []
    store = SwapStore(world.db, writable=False)
    try:
        assert not store.locked(SEV_KEY, 1, 1, world.clock.t)
    finally:
        store.close()


def test_replacement_audited_before_the_re_grab_does_not_heal(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    run_cycle(world)

    world.nzb.episode_files.append(
        {"id": 312, "seriesId": NZB_SERIES, "seasonNumber": 1, "path": NEW_PATH}
    )
    next(item for item in world.nzb.episodes if item["id"] == NZB_EPISODE).update(episodeFileId=312)
    world.health.members = [
        {"path": NEW_PATH, "state": "healthy", "confirmed": False, "checked_at": iso(T0 - HOUR)}
    ]
    world.clock.t = T0 + 3 * HOUR
    run_cycle(world)

    row = row_of(world)
    assert row is not None
    assert row.state == ACTIVE
    assert row.step == "regrab_wait"


# ---- T15: guards -----------------------------------------------------------------


def test_thirty_day_lock_stops_a_new_swap_for_the_episode(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    store = SwapStore(world.db, writable=True)
    store.lock(SEV_KEY, 1, 1, T0 + LOCK_SECONDS)
    store.close()

    result = run_cycle(world)

    assert result.started == 0
    assert world.transport.writes == []


def test_daily_cap_defers_the_disk_move_but_not_the_re_grab(tmp_path: Any) -> None:
    world = make_world(tmp_path, max_per_day=0)
    run_cycle(world)
    assert len(sent(world, "sonarr-nzb.test", "POST", f"/history/failed/{GRAB}")) == 1

    world.clock.t = T0 + REGRAB_WINDOW_SECONDS + 60
    run_cycle(world)

    assert sent(world, "sonarr-disk.test", "POST") == []
    row = row_of(world)
    assert row is not None
    assert row.step == "regrab_wait"


def test_tripped_breaker_acts_on_nothing(tmp_path: Any) -> None:
    world = make_world(tmp_path, tripped=True)
    result = run_cycle(world)

    assert result.tripped is True
    assert world.transport.writes == []
    sonarr_calls = [call for call in world.transport.calls if "nzbvfs" not in call.host]
    assert sonarr_calls == []


def test_dry_run_writes_nothing_and_creates_no_state_file(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    run_cycle(world, apply=False)
    world.clock.t = T0 + REGRAB_WINDOW_SECONDS + 60
    run_cycle(world, apply=False)

    assert world.transport.writes == []
    assert not os.path.exists(world.db)


def test_sonarr_error_stops_the_cycle_and_is_recorded(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    run_cycle(world)
    world.clock.t = T0 + REGRAB_WINDOW_SECONDS + 60
    world.disk.fail_status = 500

    with pytest.raises(ApiError, match="HTTP 500"):
        run_cycle(world)

    row = row_of(world)
    assert row is not None
    # The disk-move step was recorded before the failing Sonarr call; it resumes there.
    assert row.step == "disk_series"
    assert row.last_error is not None
    assert "HTTP 500" in row.last_error
    assert sent(world, "sonarr-disk.test", "POST", "/command") == []

    world.disk.fail_status = None
    run_cycle(world)
    row = row_of(world)
    assert row is not None
    assert row.step == "disk_wait"


# ---- configuration and the cli seam ----------------------------------------------


def _env(pair_env: dict[str, str], **extra: str) -> dict[str, str]:
    return {**pair_env, **extra}


def test_swap_is_off_by_default_and_the_cli_never_reads_health(
    config: Config, make_pair: Callable[..., Any]
) -> None:
    assert config.swap_to_disk is False
    assert config.max_swaps_per_day == 20
    _, _, transport = make_pair()
    transport.servers["nzbvfs.test"] = FakeHealth(
        "nzbvfs.test", "health-key", members=[unplayable()]
    )

    code = run(config, once=True, transport_factory=lambda: transport)

    assert code == 0
    assert [call for call in transport.calls if call.host == "nzbvfs.test"] == []


def test_swap_flag_without_nzbvfs_settings_is_refused(pair_env: dict[str, str]) -> None:
    with pytest.raises(ConfigError, match="NZBVFS_URL"):
        Config.from_env(_env(pair_env, ARR_SYNC_SWAP_TO_DISK="true"))


def test_swap_settings_are_read_from_the_environment(pair_env: dict[str, str]) -> None:
    config = Config.from_env(
        _env(
            pair_env,
            ARR_SYNC_SWAP_TO_DISK="true",
            NZBVFS_URL="http://nzbvfs.test:8080",
            NZBVFS_API_KEY="health-key",
            ARR_SYNC_STATE="/var/lib/arr-sync/state.sqlite",
            ARR_SYNC_MAX_SWAPS_PER_DAY="5",
            ARR_SYNC_DISK_ROOT_FOLDER="/tv",
            ARR_SYNC_DISK_QUALITY_PROFILE_ID="4",
        )
    )
    assert config.swap_to_disk is True
    assert config.nzbvfs is not None
    assert config.nzbvfs.base_url == "http://nzbvfs.test:8080"
    assert "health-key" not in repr(config.nzbvfs)
    assert config.state_path == "/var/lib/arr-sync/state.sqlite"
    assert config.max_swaps_per_day == 5
    assert config.disk_root_folder == "/tv"
    assert config.disk_quality_profile_id == 4


def test_negative_swap_cap_is_refused(pair_env: dict[str, str]) -> None:
    with pytest.raises(ConfigError, match="ARR_SYNC_MAX_SWAPS_PER_DAY"):
        Config.from_env(_env(pair_env, ARR_SYNC_MAX_SWAPS_PER_DAY="-1"))


def test_cli_cycle_with_swaps_on_and_dry_run_writes_nothing(tmp_path: Any, config: Config) -> None:
    world = make_world(tmp_path)
    swap_config = replace(
        config,
        swap_to_disk=True,
        nzbvfs=NzbvfsConfig(base_url="http://nzbvfs.test:8080", api_key="health-key"),
        state_path=str(tmp_path / "cli-state.sqlite"),
    )
    code = run(swap_config, once=True, transport_factory=lambda: world.transport)

    assert code == 0
    assert world.transport.writes == []
    assert not os.path.exists(swap_config.state_path)
    assert sent(world, "nzbvfs.test", "GET", "/api/health/members")
