"""Disk to Usenet (WI-4453): T14 (probe gates and swap, restarts at each step) and T15 (guards).

The world is one Severance episode owned by sonarr-disk, with a 1080p WEB-DL file.
sonarr-nzb does not have the series yet. Each cycle builds a fresh ProbeCycle over
the same sqlite file, so every cycle is a restart.
"""

from __future__ import annotations

import os
import sqlite3
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import pytest

from arr_sync.config import Config, InstanceConfig, NzbvfsConfig
from arr_sync.errors import ConfigError
from arr_sync.health import NzbvfsHealthClient, parse_snapshot
from arr_sync.metrics import Metrics
from arr_sync.ownership import plan_cycle
from arr_sync.probe import PROBE_WINDOW_SECONDS, ProbeCycle, ProbeResult
from arr_sync.sonarr import SonarrClient
from arr_sync.state import ACTIVE, CANCELLED, DONE, SCHEMA, SwapRow, SwapStore
from arr_sync.swap import LOCK_SECONDS
from fakes import Call, FakeArr, FakeHealth, RoutingTransport

T0 = 1_800_000_000.0
HOUR = 3600
DAY = 86400
KEY = "tvdb:371980"
DISK_PATH = "/tv/Severance/Season 01/Severance - S01E01.mkv"
NZB_ROOT = "/mnt/nzbvfs/library"
NZB_PATH = "/mnt/nzbvfs/library/Severance/Season 01/Severance - S01E01.mkv"
DISK_SERIES = 9
DISK_EPISODE = 901
DISK_FILE = 701
NZB_FILE = 801
Q_720 = 3
Q_1080_WEB = 7
Q_BLURAY = 9
# Later in the profile is better: 720p WEB-DL < 1080p WEB-DL < 1080p Bluray.
PROFILE_ITEMS = [
    {"quality": {"id": Q_720, "name": "WEBDL-720p"}, "items": [], "allowed": True},
    {"quality": {"id": Q_1080_WEB, "name": "WEBDL-1080p"}, "items": [], "allowed": True},
    {"quality": {"id": Q_BLURAY, "name": "Bluray-1080p"}, "items": [], "allowed": True},
]

DISK_CFG = InstanceConfig(
    "sonarr-disk", "sonarr", "disk", "http://sonarr-disk.test:8989/sonarr", "disk-key"
)
NZB_CFG = InstanceConfig(
    "sonarr-nzb", "sonarr", "nzb", "http://sonarr-nzb.test:8989/sonarr", "nzb-key"
)
HEALTH_CFG = NzbvfsConfig(base_url="http://nzbvfs.test:8080", api_key="health-key")


def iso(seconds: float) -> str:
    return datetime.fromtimestamp(seconds, UTC).isoformat().replace("+00:00", "Z")


def member(
    checked: float,
    *,
    state: str = "healthy",
    clean: int = 3,
    span_days: int = 30,
) -> dict[str, Any]:
    """The nzbvfs publication for the nzb file. Three clean full audits over ``span_days``."""
    full = checked - DAY
    return {
        "path": NZB_PATH,
        "state": state,
        "confirmed": False,
        "checked_at": iso(checked),
        "full_checked_at": iso(full),
        "clean_full_audits": clean,
        "first_clean_at": iso(full - span_days * DAY),
        "segments_missing": 0,
        "reason": "",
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
    metrics: Metrics = field(default_factory=Metrics)
    require_bin: bool = True
    max_per_day: int = 20
    probes_per_day: int = 3
    crash_at: str | None = None
    crashed: list[str] = field(default_factory=list)


def make_world(tmp_path: Any, *, recycle_bin: str = "/recycle") -> World:
    disk = FakeArr(
        "sonarr-disk.test",
        "disk-key",
        series=[
            {
                "id": DISK_SERIES,
                "tvdbId": 371980,
                "title": "Severance",
                "path": "/tv/Severance",
                "tags": [],
                "qualityProfileId": 4,
            }
        ],
        episodes=[
            _episode(DISK_EPISODE, DISK_SERIES, 1, 1, monitored=True, file_id=DISK_FILE),
            _episode(902, DISK_SERIES, 1, 2, monitored=False, file_id=0),
        ],
        episode_files=[
            {
                "id": DISK_FILE,
                "seriesId": DISK_SERIES,
                "seasonNumber": 1,
                "path": DISK_PATH,
                "quality": {"quality": {"id": Q_1080_WEB, "name": "WEBDL-1080p"}},
            }
        ],
        quality_profiles=[{"id": 4, "name": "HD", "items": PROFILE_ITEMS}],
        media_management={"recycleBin": recycle_bin},
    )
    nzb = FakeArr(
        "sonarr-nzb.test",
        "nzb-key",
        series=[],
        lookup=[{"tvdbId": 371980, "title": "Severance", "path": "", "titleSlug": "severance"}],
        quality_profiles=[{"id": 2, "name": "Any", "items": PROFILE_ITEMS}],
        episodes_on_add={371980: [_episode(0, 0, 1, 1, monitored=False, file_id=0)]},
    )
    health = FakeHealth("nzbvfs.test", "health-key", members=[], tripped=False)
    return World(
        disk=disk,
        nzb=nzb,
        health=health,
        transport=RoutingTransport([disk, nzb, health]),
        db=str(tmp_path / "state.sqlite"),
        clock=Clock(T0),
        require_bin=True,
    )


def _episode(
    episode_id: int, series_id: int, season: int, number: int, *, monitored: bool, file_id: int
) -> dict[str, Any]:
    return {
        "id": episode_id,
        "seriesId": series_id,
        "tvdbId": 371980,
        "seasonNumber": season,
        "episodeNumber": number,
        "episodeFileId": file_id,
        "hasFile": file_id != 0,
        "monitored": monitored,
    }


def run_probe(world: World, *, apply: bool = True) -> ProbeResult:
    store = SwapStore(world.db, writable=apply)
    if world.crash_at is not None and not world.crashed:
        original = store.update
        target = world.crash_at

        def crashing(row: SwapRow, now: float, **fields: Any) -> None:
            if fields.get("step") == target:
                world.crashed.append(target)
                raise RuntimeError(f"simulated crash after step {target}")
            original(row, now, **fields)

        store.update = crashing  # type: ignore[method-assign]
    try:
        cycle = ProbeCycle(
            disk=SonarrClient(DISK_CFG, transport=world.transport, timeout=5),
            nzb=SonarrClient(NZB_CFG, transport=world.transport, timeout=5),
            health=NzbvfsHealthClient(HEALTH_CFG, transport=world.transport, timeout=5),
            store=store,
            metrics=world.metrics,
            apply=apply,
            max_swaps_per_day=world.max_per_day,
            probes_per_day=world.probes_per_day,
            nzb_root_folder=NZB_ROOT,
            require_recycle_bin=world.require_bin,
            now=world.clock,
        )
        return cycle.run_cycle()
    finally:
        store.close()


def row_of(world: World) -> SwapRow | None:
    store = SwapStore(world.db, writable=False)
    try:
        return store.get(KEY, 1, 1)
    finally:
        store.close()


def sent(world: World, host: str, method: str, suffix: str = "") -> list[Call]:
    return [
        call
        for call in world.transport.calls
        if call.host == host and call.method == method and call.path.endswith(suffix)
    ]


def disk_writes(world: World) -> list[Call]:
    return [call for call in world.transport.writes if call.host == "sonarr-disk.test"]


def import_nzb(world: World, quality: int = Q_BLURAY) -> None:
    """Stand in for sonarr-nzb importing the probe's download."""
    episode = world.nzb.episodes[0]
    world.nzb.episode_files.append(
        {
            "id": NZB_FILE,
            "seriesId": episode["seriesId"],
            "seasonNumber": 1,
            "path": NZB_PATH,
            "quality": {"quality": {"id": quality, "name": "imported"}},
        }
    )
    episode.update(episodeFileId=NZB_FILE, hasFile=True)


def assert_probe_started(world: World) -> None:
    assert len(world.nzb.series) == 1
    assert world.nzb.series[0]["tvdbId"] == 371980
    assert len(world.nzb.episodes) == 1
    nzb_episode = world.nzb.episodes[0]
    assert nzb_episode["monitored"] is True
    assert len(sent(world, "sonarr-nzb.test", "POST", "/command")) == 1
    store = SwapStore(world.db, writable=False)
    try:
        assert int(nzb_episode["id"]) in store.probe_ids()
    finally:
        store.close()
    disk_episode = next(item for item in world.disk.episodes if item["id"] == DISK_EPISODE)
    assert disk_episode["monitored"] is True
    assert any(item["id"] == DISK_FILE for item in world.disk.episode_files)
    assert disk_writes(world) == []


def assert_swapped(world: World) -> None:
    disk_episode = next(item for item in world.disk.episodes if item["id"] == DISK_EPISODE)
    assert disk_episode["monitored"] is False
    assert not any(item["id"] == DISK_FILE for item in world.disk.episode_files)
    assert len(sent(world, "sonarr-disk.test", "DELETE", f"/episodefile/{DISK_FILE}")) == 1
    nzb_episode = world.nzb.episodes[0]
    assert nzb_episode["monitored"] is True
    assert any(item["id"] == NZB_FILE for item in world.nzb.episode_files)
    row = row_of(world)
    assert row is not None
    assert (row.state, row.outcome, row.step) == (DONE, "swapped", "done")
    store = SwapStore(world.db, writable=False)
    try:
        assert store.locked(KEY, 1, 1, world.clock.t)
    finally:
        store.close()


def assert_dropped(world: World) -> None:
    disk_episode = next(item for item in world.disk.episodes if item["id"] == DISK_EPISODE)
    assert disk_episode["monitored"] is True
    assert any(item["id"] == DISK_FILE for item in world.disk.episode_files)
    assert sent(world, "sonarr-disk.test", "DELETE") == []
    assert not any(item["id"] == NZB_FILE for item in world.nzb.episode_files)
    assert world.nzb.episodes[0]["monitored"] is False
    row = row_of(world)
    assert row is not None
    assert (row.state, row.outcome) == (CANCELLED, "dropped")
    store = SwapStore(world.db, writable=False)
    try:
        assert store.locked(KEY, 1, 1, world.clock.t)
    finally:
        store.close()


# ---- T14: the gates and the swap ---------------------------------------------------


def test_probe_keeps_disk_ownership_and_file_while_nzb_searches(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    result = run_probe(world)

    assert result.started == 1
    assert_probe_started(world)
    row = row_of(world)
    assert row is not None
    assert (row.state, row.step) == (ACTIVE, "probe_wait")


def test_gates_pass_then_a_fresh_healthy_audit_swaps_to_nzb(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    run_probe(world)
    import_nzb(world)
    world.clock.t = T0 + HOUR
    world.health.members = [member(T0 - DAY)]
    run_probe(world)

    row = row_of(world)
    assert row is not None
    assert row.step == "await_audit"
    assert disk_writes(world) == []

    world.clock.t = T0 + 2 * HOUR
    world.health.members = [member(T0 + 2 * HOUR)]
    run_probe(world)

    assert_swapped(world)


@pytest.mark.parametrize(
    "case",
    ["quality_lower", "degraded", "two_audits", "short_span", "not_imported"],
)
def test_each_gate_blocks_alone_and_the_probe_is_dropped(tmp_path: Any, case: str) -> None:
    world = make_world(tmp_path)
    run_probe(world)
    if case != "not_imported":
        import_nzb(world, quality=Q_720 if case == "quality_lower" else Q_BLURAY)
    world.health.members = [
        member(
            T0,
            state="degraded" if case == "degraded" else "healthy",
            clean=2 if case == "two_audits" else 3,
            span_days=10 if case == "short_span" else 30,
        )
    ]
    world.clock.t = T0 + HOUR
    run_probe(world)

    if case in ("two_audits", "short_span", "not_imported"):
        row = row_of(world)
        assert row is not None
        assert row.state == ACTIVE
        world.clock.t = T0 + PROBE_WINDOW_SECONDS + HOUR
        run_probe(world)

    assert_dropped(world)


def test_audit_after_the_gates_that_is_not_healthy_drops_before_any_disk_write(
    tmp_path: Any,
) -> None:
    world = make_world(tmp_path)
    run_probe(world)
    import_nzb(world)
    world.clock.t = T0 + HOUR
    world.health.members = [member(T0 - DAY)]
    run_probe(world)

    world.clock.t = T0 + 2 * HOUR
    world.health.members = [member(T0 + 2 * HOUR, state="degraded")]
    run_probe(world)

    assert_dropped(world)
    assert disk_writes(world) == []


def test_failed_audit_in_the_delete_cycle_cancels_and_restores_the_disk_monitor(
    tmp_path: Any,
) -> None:
    world = make_world(tmp_path)
    world.crash_at = "swap_delete"
    run_probe(world)
    import_nzb(world)
    world.clock.t = T0 + HOUR
    world.health.members = [member(T0 - DAY)]
    run_probe(world)

    world.clock.t = T0 + 2 * HOUR
    world.health.members = [member(T0 + 2 * HOUR)]
    with pytest.raises(RuntimeError, match="swap_delete"):
        run_probe(world)
    # The disk monitor was cleared and the nzb copy monitored before the crash.
    disk_episode = next(item for item in world.disk.episodes if item["id"] == DISK_EPISODE)
    assert disk_episode["monitored"] is False

    world.clock.t = T0 + 3 * HOUR
    world.health.members = [member(T0 + 3 * HOUR, state="degraded")]
    run_probe(world)

    assert_dropped(world)
    assert sent(world, "sonarr-disk.test", "DELETE") == []


@pytest.mark.parametrize(
    "crash_at",
    [
        "probe_monitor",
        "probe_search",
        "probe_wait",
        "await_audit",
        "recycle_check",
        "swap_disk_unmonitor",
        "swap_nzb_monitor",
        "swap_delete",
        "done",
    ],
)
def test_restart_at_each_recorded_step_is_safe(tmp_path: Any, crash_at: str) -> None:
    world = make_world(tmp_path)
    world.crash_at = crash_at
    for hour in range(24):
        world.clock.t = T0 + hour * HOUR
        # A fresh, healthy, fully gated audit each hour: gates pass as soon as the file lands.
        world.health.members = [member(world.clock.t)]
        if hour >= 1 and not world.nzb.episode_files and world.nzb.episodes:
            import_nzb(world)
        try:
            run_probe(world)
        except RuntimeError:
            continue

    assert world.crashed == [crash_at]
    assert len(sent(world, "sonarr-nzb.test", "POST", "/series")) == 1
    assert len(sent(world, "sonarr-disk.test", "DELETE", f"/episodefile/{DISK_FILE}")) == 1
    assert_swapped(world)


def _gates_pass_and_hold_at_recycle_check(world: World) -> None:
    """Gates pass and a healthy audit lands, but the daily cap (max_per_day=0) holds the swap."""
    run_probe(world)
    import_nzb(world)
    world.clock.t = T0 + HOUR
    world.health.members = [member(T0 - DAY)]
    run_probe(world)
    world.clock.t = T0 + 2 * HOUR
    world.health.members = [member(T0 + 2 * HOUR)]
    run_probe(world)
    row = row_of(world)
    assert row is not None
    assert (row.state, row.step) == (ACTIVE, "recycle_check")


def test_cap_held_swap_never_deletes_on_an_audit_from_before_the_hold(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    world.max_per_day = 0
    _gates_pass_and_hold_at_recycle_check(world)

    # A day later the cap lets the swap through. The newest audit is still the pre-hold one.
    world.max_per_day = 20
    world.clock.t = T0 + DAY + 2 * HOUR
    run_probe(world)

    row = row_of(world)
    assert row is not None
    assert (row.state, row.step) == (ACTIVE, "swap_delete")
    assert row.swap_at == T0 + DAY + 2 * HOUR
    assert sent(world, "sonarr-disk.test", "DELETE") == []
    assert any(item["id"] == DISK_FILE for item in world.disk.episode_files)

    # More cycles on that same stale audit still delete nothing.
    world.clock.t = T0 + DAY + 5 * HOUR
    run_probe(world)
    assert sent(world, "sonarr-disk.test", "DELETE") == []
    assert any(item["id"] == DISK_FILE for item in world.disk.episode_files)

    # Only a healthy audit checked after swap_at lets the delete go ahead.
    world.clock.t = T0 + DAY + 6 * HOUR
    world.health.members = [member(T0 + DAY + 6 * HOUR)]
    run_probe(world)
    assert_swapped(world)


def test_delete_refuses_a_disk_file_that_is_not_the_probed_one(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    world.max_per_day = 0
    _gates_pass_and_hold_at_recycle_check(world)

    # While the swap is held, the disk episode gets a different file the gates never judged.
    replacement = 702
    world.disk.episode_files.append(
        {
            "id": replacement,
            "seriesId": DISK_SERIES,
            "seasonNumber": 1,
            "path": "/tv/Severance/Season 01/Severance - S01E01 (2).mkv",
            "quality": {"quality": {"id": Q_BLURAY, "name": "Bluray-1080p"}},
        }
    )
    disk_episode = next(item for item in world.disk.episodes if item["id"] == DISK_EPISODE)
    disk_episode["episodeFileId"] = replacement

    world.max_per_day = 20
    world.clock.t = T0 + DAY + 2 * HOUR
    world.health.members = [member(T0 + DAY + 2 * HOUR)]
    run_probe(world)

    assert_dropped(world)
    assert sent(world, "sonarr-disk.test", "DELETE") == []
    assert any(item["id"] == replacement for item in world.disk.episode_files)


def test_swap_at_backfill_covers_probes_already_past_recycle_check(tmp_path: Any) -> None:
    path = str(tmp_path / "old-state.sqlite")
    db = sqlite3.connect(path)
    db.executescript(SCHEMA)  # the state schema before swap_at existed
    past = (KEY, 1, 1, "to_nzb", "swap_delete", ACTIVE, T0, T0 + 5 * HOUR)
    waiting = ("tvdb:1", 1, 2, "to_nzb", "probe_wait", ACTIVE, T0, T0 + 5 * HOUR)
    db.executemany(
        "INSERT INTO swaps (key, season, episode, direction, step, state, started_at, updated_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        [past, waiting],
    )
    db.commit()
    db.close()

    store = SwapStore(path)
    try:
        migrated = store.get(KEY, 1, 1)
        assert migrated is not None and migrated.swap_at == T0 + 5 * HOUR
        untouched = store.get("tvdb:1", 1, 2)
        assert untouched is not None and untouched.swap_at is None
    finally:
        store.close()


# ---- T15: guards ---------------------------------------------------------------------


def test_missing_recycle_bin_refuses_the_delete_and_counts_it(tmp_path: Any) -> None:
    world = make_world(tmp_path, recycle_bin="")
    run_probe(world)
    import_nzb(world)
    world.clock.t = T0 + HOUR
    world.health.members = [member(T0 - DAY)]
    run_probe(world)
    world.clock.t = T0 + 2 * HOUR
    world.health.members = [member(T0 + 2 * HOUR)]
    run_probe(world)

    row = row_of(world)
    assert row is not None
    assert (row.state, row.step) == (ACTIVE, "recycle_check")
    disk_episode = next(item for item in world.disk.episodes if item["id"] == DISK_EPISODE)
    assert disk_episode["monitored"] is True
    assert disk_writes(world) == []
    assert world.metrics.get("swap_refused_total", reason="recycle_bin_missing") >= 1


def test_recycle_bin_off_switch_allows_the_delete_without_one(tmp_path: Any) -> None:
    world = make_world(tmp_path, recycle_bin="")
    world.require_bin = False
    run_probe(world)
    import_nzb(world)
    world.clock.t = T0 + HOUR
    world.health.members = [member(T0 - DAY)]
    run_probe(world)
    world.clock.t = T0 + 2 * HOUR
    world.health.members = [member(T0 + 2 * HOUR)]
    run_probe(world)

    assert_swapped(world)
    assert world.metrics.get("swap_refused_total", reason="recycle_bin_missing") == 0


def test_daily_swap_cap_defers_before_any_disk_write(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    world.max_per_day = 0
    run_probe(world)
    import_nzb(world)
    world.clock.t = T0 + HOUR
    world.health.members = [member(T0 - DAY)]
    run_probe(world)
    world.clock.t = T0 + 2 * HOUR
    world.health.members = [member(T0 + 2 * HOUR)]
    run_probe(world)

    row = row_of(world)
    assert row is not None
    assert row.step == "recycle_check"
    assert disk_writes(world) == []


def test_zero_probes_per_day_starts_nothing(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    world.probes_per_day = 0
    result = run_probe(world)

    assert result.started == 0
    assert world.transport.writes == []


def test_dry_run_writes_nothing_and_creates_no_state_file(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    run_probe(world, apply=False)
    world.clock.t = T0 + HOUR
    run_probe(world, apply=False)

    assert world.transport.writes == []
    assert not os.path.exists(world.db)


def test_tripped_breaker_starts_and_advances_nothing(tmp_path: Any) -> None:
    world = make_world(tmp_path)
    world.health.tripped = True
    result = run_probe(world)

    assert result.tripped is True
    assert world.transport.writes == []


def test_open_probe_is_never_resolved_by_the_pair_planner() -> None:
    """A probe is monitored on both sides while disk keeps its file; the planner leaves it."""
    disk_series = [{"id": 9, "tvdbId": 371980, "title": "Severance", "tags": []}]
    nzb_series = [{"id": 1, "tvdbId": 371980, "title": "Severance", "tags": []}]
    disk_eps = [_episode(DISK_EPISODE, 9, 1, 1, monitored=True, file_id=DISK_FILE)]
    nzb_eps = [_episode(11, 1, 1, 1, monitored=True, file_id=0)]
    episodes = {KEY: (disk_eps, nzb_eps)}

    kept = plan_cycle(
        disk_series,
        nzb_series,
        [],
        [],
        tag_disk="owner:disk",
        tag_nzb="owner:nzb",
        episodes=episodes,
        probes=frozenset({11}),
    )
    resolved = plan_cycle(
        disk_series,
        nzb_series,
        [],
        [],
        tag_disk="owner:disk",
        tag_nzb="owner:nzb",
        episodes=episodes,
    )
    assert kept.episode_actions == ()
    assert [(action.side, action.owner) for action in resolved.episode_actions] == [("nzb", "disk")]


def test_probe_gate_thresholds_match_the_design() -> None:
    def parsed(**overrides: Any) -> Any:
        payload = {"tripped": False, "members": [{**member(T0, **overrides), "path": NZB_PATH}]}
        return parse_snapshot(payload).get(NZB_PATH)

    assert parsed().clean_for_probe() is True
    assert parsed(clean=2).clean_for_probe() is False
    assert parsed(span_days=20).clean_for_probe() is False
    assert parsed(state="degraded").clean_for_probe() is False


# ---- configuration -------------------------------------------------------------------


def test_swap_to_nzb_is_off_by_default_and_recycle_bin_is_required(
    pair_env: dict[str, str],
) -> None:
    config = Config.from_env(pair_env)

    assert config.swap_to_nzb is False
    assert config.require_recycle_bin is True
    assert config.probes_per_day == 3


@pytest.mark.parametrize(("raw", "expected"), [("0", False), ("1", True)])
def test_recycle_bin_guard_reads_both_ways(
    pair_env: dict[str, str], raw: str, expected: bool
) -> None:
    config = Config.from_env({**pair_env, "ARR_SYNC_REQUIRE_RECYCLE_BIN": raw})

    assert config.require_recycle_bin is expected


def test_swap_to_nzb_needs_the_nzb_root_folder_and_the_health_endpoint(
    pair_env: dict[str, str],
) -> None:
    with pytest.raises(ConfigError, match="NZBVFS_URL"):
        Config.from_env({**pair_env, "ARR_SYNC_SWAP_TO_NZB": "true"})
    with pytest.raises(ConfigError, match="ARR_SYNC_NZB_ROOT_FOLDER"):
        Config.from_env(
            {
                **pair_env,
                "ARR_SYNC_SWAP_TO_NZB": "true",
                "NZBVFS_URL": "http://nzbvfs.test:8080",
                "NZBVFS_API_KEY": "health-key",
            }
        )


def test_probe_pass_state_and_lock_constants_are_the_design_values() -> None:
    assert PROBE_WINDOW_SECONDS == 30 * DAY
    assert LOCK_SECONDS == 30 * DAY
