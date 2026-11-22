"""Move a disk episode to Usenet once it passes the audit gates (WI-4453, design §3.4).

A disk-owned episode is probed: its series is added to sonarr-nzb if absent, the
episode is monitored there and searched. Disk stays the owner and keeps its file.
The probe passes when every gate holds:

1. the nzb file is imported;
2. its quality is equal or better than the disk file's by the disk series'
   quality profile order (a later item in the profile is better, as in
   Sonarr's cutoff order);
3. nzbvfs reports the file healthy on three full audits spanning 21 days.

A passing probe then waits for a fresh sample audit that is healthy, and only
then swaps: disk unmonitored, nzb monitored, and the disk file deleted through
the Sonarr API, which needs a recycle bin unless ARR_SYNC_REQUIRE_RECYCLE_BIN=0.
A failure in the delete cycle cancels the swap: the disk monitor is restored
and the nzb file unlinked. A probe that fails a gate, or has not passed within
30 days, is dropped the same way.

Every step is recorded before the next one starts, as in swap.py, so a restart
resumes at the recorded step, and every step checks Sonarr before it writes.
Dry-run reads everything and writes nothing.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any

from .errors import ArrSyncError, SwapError
from .health import (
    STATE_DEGRADED,
    STATE_HEALTHY,
    STATE_UNPLAYABLE,
    HealthSnapshot,
    Member,
    NzbvfsHealthClient,
)
from .metrics import Metrics
from .ownership import series_key
from .sonarr import SonarrClient
from .state import ACTIVE, CANCELLED, DONE, SwapRow, SwapStore, log_fields, release_of
from .swap import (
    LOCK_SECONDS,
    SEARCH_RETRY_SECONDS,
    _checked_since,
    _find_by_id,
    _find_season_episode,
    _find_series,
    _season_episode,
    add_series,
)

LOGGER = logging.getLogger(__name__)

DIRECTION = "to_nzb"
# Counts probes started per UTC day, separately from the swap cap.
PROBE_COUNT = "probe"
PROBE_WINDOW_SECONDS = 30 * 86400


@dataclass(frozen=True)
class ProbeResult:
    started: int = 0
    completed: int = 0
    dropped: int = 0
    refused: int = 0
    tripped: bool = False


class ProbeCycle:
    """One pass over the open probes and, when the daily quota allows, new probes."""

    def __init__(
        self,
        *,
        disk: SonarrClient,
        nzb: SonarrClient,
        health: NzbvfsHealthClient,
        store: SwapStore,
        metrics: Metrics,
        apply: bool,
        max_swaps_per_day: int,
        probes_per_day: int,
        nzb_root_folder: str | None,
        nzb_quality_profile_id: int | None = None,
        require_recycle_bin: bool = True,
        logger: logging.Logger | None = None,
        now: Callable[[], float] = time.time,
    ) -> None:
        self.disk = disk
        self.nzb = nzb
        self.health = health
        self.store = store
        self.metrics = metrics
        self.apply = apply
        self.max_swaps_per_day = max_swaps_per_day
        self.probes_per_day = probes_per_day
        self.nzb_root_folder = nzb_root_folder
        self.nzb_quality_profile_id = nzb_quality_profile_id
        self.require_recycle_bin = require_recycle_bin
        self.log = logger or LOGGER
        self.now = now
        self._outcomes: dict[str, int] = {}

    def run_cycle(self) -> ProbeResult:
        snapshot = self.health.snapshot()
        if snapshot.tripped:
            self.log.warning("nzbvfs audit breaker is tripped; no probe acts this cycle")
            return ProbeResult(tripped=True)

        self._outcomes = {}
        for row in self.store.active(DIRECTION):
            if not self.apply:
                self.log.info(
                    "dry-run would resume probe %s step=%s",
                    log_fields(row.key, row.season, row.episode, row.release),
                    row.step,
                )
                continue
            self._run_row(row, snapshot)

        started = 0
        room = self.probes_per_day - self.store.starts_today(PROBE_COUNT, self.now())
        if room > 0 and self.nzb_root_folder is None:
            self.log.warning("ARR_SYNC_NZB_ROOT_FOLDER is not set; no new probe is started")
        elif room > 0:
            for key, series, episode in self._candidates():
                if started >= room:
                    break
                season, number = _season_episode(episode)
                if not self.apply:
                    self.log.info(
                        "dry-run would start probe %s",
                        log_fields(key, season, number, None),
                    )
                    started += 1
                    continue
                self._start(key, series, episode)
                started += 1
                row = self.store.get(key, season, number)
                if row is not None:
                    self._run_row(row, snapshot)

        return ProbeResult(
            started=started,
            completed=self._outcomes.get("swapped", 0),
            dropped=self._outcomes.get("dropped", 0),
            refused=self._outcomes.get("refused", 0),
        )

    def _outcome(self, name: str) -> None:
        self._outcomes[name] = self._outcomes.get(name, 0) + 1
        self.metrics.increment("to_nzb_total", outcome=name)

    # ---- start -----------------------------------------------------------

    def _candidates(self) -> Iterator[tuple[str, dict[str, Any], dict[str, Any]]]:
        """Disk-owned episodes with a file, not yet probed or locked, in a fixed order."""
        now = self.now()
        for series in sorted(self.disk.list_series(), key=series_key):
            key = series_key(series)
            if not key.startswith("tvdb:"):
                continue
            episodes = [
                item
                for item in self.disk.list_episodes(int(series["id"]))
                if item.get("hasFile") and item.get("monitored") and item.get("episodeFileId")
            ]
            for episode in sorted(episodes, key=_season_episode):
                season, number = _season_episode(episode)
                if self.store.get(key, season, number) is not None:
                    continue
                if self.store.locked(key, season, number, now):
                    continue
                yield key, series, episode

    def _start(self, key: str, series: dict[str, Any], episode: dict[str, Any]) -> None:
        season, number = _season_episode(episode)
        now = self.now()
        self.store.start(
            {
                "key": key,
                "season": season,
                "episode": number,
                "direction": DIRECTION,
                "step": "probe_series",
                "state": ACTIVE,
                "outcome": None,
                "nzb_series_id": None,
                "nzb_episode_id": None,
                "original_file_id": int(episode["episodeFileId"]),
                "history_id": None,
                "regrab_at": None,
                "deadline": now + PROBE_WINDOW_SECONDS,
                "disk_series_id": int(series["id"]),
                "disk_episode_id": int(episode["id"]),
                "searched_at": None,
                "last_error": None,
                "started_at": now,
                "updated_at": now,
                "gates_at": None,
            }
        )
        self.store.count_start(PROBE_COUNT, now)
        self._outcome("probed")
        self.log.info("probe started %s", log_fields(key, season, number, None))

    # ---- advance -----------------------------------------------------------

    def _run_row(self, row: SwapRow, snapshot: HealthSnapshot) -> None:
        try:
            current: SwapRow | None = row
            while current is not None and current.state == ACTIVE:
                current = self._step(current, snapshot)
        except ArrSyncError as error:
            self.store.update(row, self.now(), last_error=str(error))
            raise

    def _step(self, row: SwapRow, snapshot: HealthSnapshot) -> SwapRow | None:
        """Run one step. Returns the row at its next step, or None to wait."""
        handlers: dict[str, Callable[[SwapRow, HealthSnapshot], SwapRow | None]] = {
            "probe_series": lambda r, _s: self._probe_series(r),
            "probe_monitor": lambda r, _s: self._probe_monitor(r),
            "probe_search": lambda r, _s: self._probe_search(r),
            "probe_wait": self._probe_wait,
            "await_audit": self._await_audit,
            "recycle_check": lambda r, _s: self._recycle_check(r),
            "swap_disk_unmonitor": lambda r, _s: self._swap_disk_unmonitor(r),
            "swap_nzb_monitor": lambda r, _s: self._swap_nzb_monitor(r),
            "swap_delete": self._swap_delete,
        }
        handler = handlers.get(row.step)
        if handler is None:
            raise SwapError(f"unknown probe step {row.step!r}")
        return handler(row, snapshot)

    def _set(self, row: SwapRow, **fields: Any) -> SwapRow:
        self.store.update(row, self.now(), **fields)
        updated = self.store.get(row.key, row.season, row.episode)
        if updated is None:
            raise SwapError("probe row vanished from the state store")
        return updated

    def _probe_series(self, row: SwapRow) -> SwapRow:
        series = _find_series(self.nzb.list_series(), row.key)
        if series is None:
            root = self.nzb_root_folder or ""
            profile = self._nzb_profile_id()
            self.log.info("adding series to sonarr-nzb key=%s unmonitored", row.key)
            series = add_series(self.nzb, row.key, root, profile)
        episode = _find_season_episode(
            self.nzb.list_episodes(int(series["id"])), row.season, row.episode
        )
        if episode is None:
            raise SwapError(f"sonarr-nzb has no S{row.season:02d}E{row.episode:02d}")
        return self._set(
            row,
            step="probe_monitor",
            nzb_series_id=int(series["id"]),
            nzb_episode_id=int(episode["id"]),
        )

    def _nzb_profile_id(self) -> int:
        if self.nzb_quality_profile_id is not None:
            return self.nzb_quality_profile_id
        profiles = self.nzb.list_quality_profiles()
        if not profiles:
            raise SwapError("sonarr-nzb has no quality profile")
        return int(profiles[0]["id"])

    def _probe_monitor(self, row: SwapRow) -> SwapRow:
        episode = self._nzb_episode(row)
        if episode is None:
            raise SwapError("sonarr-nzb episode vanished before it was monitored")
        if not episode.get("monitored"):
            self.nzb.set_episode_monitored(episode, True)
        return self._set(row, step="probe_search")

    def _probe_search(self, row: SwapRow) -> SwapRow:
        if row.searched_at is None:
            self.nzb.search_episodes([int(row.nzb_episode_id or 0)])
            self.log.info(
                "probe search started %s",
                log_fields(row.key, row.season, row.episode, row.release),
            )
            return self._set(row, step="probe_wait", searched_at=self.now())
        return self._set(row, step="probe_wait")

    def _probe_wait(self, row: SwapRow, snapshot: HealthSnapshot) -> SwapRow | None:
        verdict, reason = self._gate_verdict(row, snapshot)
        if verdict == "fail":
            return self._drop(row, reason)
        if verdict == "pass":
            self.log.info(
                "probe gates passed %s",
                log_fields(row.key, row.season, row.episode, row.release),
            )
            return self._set(row, step="await_audit", gates_at=self.now())
        if self.now() >= float(row.deadline or 0):
            return self._drop(row, f"gates not passed within 30 days: {reason}")
        self._research_if_missing(row)
        self.log.info(
            "probe waiting %s: %s",
            log_fields(row.key, row.season, row.episode, row.release),
            reason,
        )
        return None

    def _research_if_missing(self, row: SwapRow) -> None:
        episode = self._nzb_episode(row)
        if episode is None or episode.get("hasFile"):
            return
        now = self.now()
        if now - float(row.searched_at or 0) >= SEARCH_RETRY_SECONDS:
            self.nzb.search_episodes([int(row.nzb_episode_id or 0)])
            self._set(row, searched_at=now)

    def _await_audit(self, row: SwapRow, snapshot: HealthSnapshot) -> SwapRow | None:
        """Wait for a sample audit that ran after the gates passed."""
        nzb_file = self._nzb_file(row)
        if nzb_file is None:
            return self._drop(row, "nzb file gone before the swap")
        path = str(nzb_file.get("path") or "")
        member = snapshot.get(path)
        if row.release is None and path:
            name = member.release if member is not None else None
            row = self._set(row, release=name or release_of(path))
        if member is None or not _checked_since(member, row.gates_at):
            return None
        if member.state != STATE_HEALTHY:
            return self._drop(row, f"audit after the gates is {member.state}")
        return self._set(row, step="recycle_check")

    def _recycle_check(self, row: SwapRow) -> SwapRow | None:
        if self.require_recycle_bin and not self.disk.recycle_bin_configured():
            self.log.warning(
                "swap refused: sonarr-disk has no recycle bin %s; "
                "set ARR_SYNC_REQUIRE_RECYCLE_BIN=0 to allow deletes without one",
                log_fields(row.key, row.season, row.episode, row.release),
            )
            self.metrics.increment("swap_refused_total", reason="recycle_bin_missing")
            self._outcome("refused")
            return None
        now = self.now()
        if self.store.starts_today(DIRECTION, now) >= self.max_swaps_per_day:
            self.log.warning(
                "daily swap cap reached; swap to nzb deferred %s",
                log_fields(row.key, row.season, row.episode, row.release),
            )
            return None
        self.store.count_start(DIRECTION, now)
        # The delete must see an audit checked after this moment, not one from before a hold.
        return self._set(row, step="swap_disk_unmonitor", swap_at=now)

    def _swap_disk_unmonitor(self, row: SwapRow) -> SwapRow:
        episode = _find_by_id(
            self.disk.list_episodes(int(row.disk_series_id or 0)), row.disk_episode_id
        )
        if episode is None:
            raise SwapError("sonarr-disk episode vanished before it was unmonitored")
        if episode.get("monitored"):
            self.disk.set_episode_monitored(episode, False)
        return self._set(row, step="swap_nzb_monitor")

    def _swap_nzb_monitor(self, row: SwapRow) -> SwapRow:
        episode = self._nzb_episode(row)
        if episode is None:
            raise SwapError("sonarr-nzb episode vanished before it was monitored")
        if not episode.get("monitored"):
            self.nzb.set_episode_monitored(episode, True)
        return self._set(row, step="swap_delete")

    def _swap_delete(self, row: SwapRow, snapshot: HealthSnapshot) -> SwapRow | None:
        """Delete the probed disk file, after an audit checked since swap_at is healthy.

        An audit from before swap_at does not count: the recycle and cap check may have held
        the swap for days, and the delete must follow a fresh audit (WI-4453 done-when 3).
        """
        nzb_file = self._nzb_file(row)
        if nzb_file is None:
            return self._cancel(row, "nzb file gone before the delete")
        member = snapshot.get(str(nzb_file.get("path") or ""))
        if member is None or not _checked_since(member, row.swap_at):
            return None
        if member.state != STATE_HEALTHY:
            return self._cancel(row, f"sample audit in the delete cycle is {member.state}")

        disk_episode = _find_by_id(
            self.disk.list_episodes(int(row.disk_series_id or 0)), row.disk_episode_id
        )
        if disk_episode is None:
            raise SwapError("sonarr-disk episode vanished before its file was deleted")
        file_id = int(disk_episode.get("episodeFileId") or 0)
        # 0 is a restart after the delete ran but before it was recorded: the probed file is gone.
        if file_id not in (0, row.original_file_id):
            # Another file (replaced since the probe) was never judged by the gates. Delete
            # nothing; restore the disk monitor instead.
            return self._cancel(
                row,
                f"disk file is {file_id}, not the probed {row.original_file_id}; not deleting",
            )
        disk_files = {
            int(item["id"]) for item in self.disk.list_episode_files(int(row.disk_series_id or 0))
        }
        if file_id and file_id in disk_files:
            self.disk.delete_episode_file(file_id)
        self.store.lock(row.key, row.season, row.episode, self.now() + LOCK_SECONDS)
        self._outcome("swapped")
        self.log.info(
            "swap to nzb complete %s", log_fields(row.key, row.season, row.episode, row.release)
        )
        return self._set(row, state=DONE, outcome="swapped", step="done")

    # ---- cancel and drop ----------------------------------------------------

    def _cancel(self, row: SwapRow, reason: str) -> None:
        return self._drop(row, reason, restore_disk=True)

    def _drop(self, row: SwapRow, reason: str, *, restore_disk: bool = False) -> None:
        """End a probe: restore the disk monitor if it was cleared, unlink the nzb file.

        Every write checks the state first, so a restart that repeats the drop does nothing twice.
        """
        if restore_disk:
            disk_episode = _find_by_id(
                self.disk.list_episodes(int(row.disk_series_id or 0)), row.disk_episode_id
            )
            if disk_episode is not None and not disk_episode.get("monitored"):
                self.disk.set_episode_monitored(disk_episode, True)
        episode = self._nzb_episode(row)
        if episode is not None:
            file_id = int(episode.get("episodeFileId") or 0)
            files = self.nzb.list_episode_files(int(row.nzb_series_id or 0))
            if file_id and any(int(item["id"]) == file_id for item in files):
                self.nzb.delete_episode_file(file_id)
            if episode.get("monitored"):
                self.nzb.set_episode_monitored(episode, False)
        now = self.now()
        self.store.lock(row.key, row.season, row.episode, now + LOCK_SECONDS)
        self.store.update(row, now, state=CANCELLED, outcome="dropped", last_error=reason)
        self._outcome("dropped")
        self.log.warning(
            "probe dropped %s: %s",
            log_fields(row.key, row.season, row.episode, row.release),
            reason,
        )
        return None

    # ---- gates and lookups ----------------------------------------------------

    def _gate_verdict(self, row: SwapRow, snapshot: HealthSnapshot) -> tuple[str, str]:
        """("pass" | "wait" | "fail", reason) for the three probe gates."""
        episode = self._nzb_episode(row)
        if episode is None:
            return "fail", "nzb episode gone"
        nzb_file = self._nzb_file(row)
        if not episode.get("hasFile") or nzb_file is None:
            return "wait", "nzb file not imported yet"

        disk_file = self._disk_file(row)
        if disk_file is None:
            return "fail", "disk file gone"
        if not self._quality_ok(row, nzb_file, disk_file):
            return "fail", "nzb quality is below the disk file's in the disk profile"

        member: Member | None = snapshot.get(str(nzb_file.get("path") or ""))
        if member is None:
            return "wait", "not audited by nzbvfs yet"
        if member.state in (STATE_DEGRADED, STATE_UNPLAYABLE):
            return "fail", f"nzbvfs reports the file {member.state}"
        if not member.clean_for_probe():
            return "wait", "fewer than three clean full audits spanning 21 days"
        return "pass", ""

    def _quality_ok(
        self, row: SwapRow, nzb_file: dict[str, Any], disk_file: dict[str, Any]
    ) -> bool:
        series = _find_by_id(self.disk.list_series(), row.disk_series_id)
        if series is None:
            return False
        profile = _find_by_id(
            self.disk.list_quality_profiles(), int(series.get("qualityProfileId") or 0)
        )
        if profile is None:
            return False
        order = _quality_order(profile)
        nzb_rank = order.get(_quality_id(nzb_file))
        disk_rank = order.get(_quality_id(disk_file))
        return nzb_rank is not None and disk_rank is not None and nzb_rank >= disk_rank

    def _nzb_episode(self, row: SwapRow) -> dict[str, Any] | None:
        if row.nzb_series_id is None or row.nzb_episode_id is None:
            return None
        return _find_by_id(self.nzb.list_episodes(row.nzb_series_id), row.nzb_episode_id)

    def _nzb_file(self, row: SwapRow) -> dict[str, Any] | None:
        """The nzb episode's current file, or None when it has none."""
        episode = self._nzb_episode(row)
        if episode is None:
            return None
        file_id = int(episode.get("episodeFileId") or 0)
        if not episode.get("hasFile") or not file_id:
            return None
        return next(
            (
                item
                for item in self.nzb.list_episode_files(int(row.nzb_series_id or 0))
                if int(item["id"]) == file_id
            ),
            None,
        )

    def _disk_file(self, row: SwapRow) -> dict[str, Any] | None:
        episode = _find_by_id(
            self.disk.list_episodes(int(row.disk_series_id or 0)), row.disk_episode_id
        )
        if episode is None:
            return None
        file_id = int(episode.get("episodeFileId") or 0)
        if not file_id:
            return None
        return next(
            (
                item
                for item in self.disk.list_episode_files(int(row.disk_series_id or 0))
                if int(item["id"]) == file_id
            ),
            None,
        )


def _quality_order(profile: dict[str, Any]) -> dict[int, int]:
    """Rank each quality id by its place in the profile: a later item is better."""
    ids: list[int] = []

    def walk(items: Any) -> None:
        for item in items or []:
            quality = item.get("quality")
            if isinstance(quality, dict) and quality.get("id") is not None:
                ids.append(int(quality["id"]))
            walk(item.get("items"))

    walk(profile.get("items"))
    return {quality_id: rank for rank, quality_id in enumerate(ids)}


def _quality_id(episode_file: dict[str, Any]) -> int | None:
    """The quality id of an episode file (``quality.quality.id`` in Sonarr's resource)."""
    outer = episode_file.get("quality")
    inner = outer.get("quality") if isinstance(outer, dict) else None
    value = inner.get("id") if isinstance(inner, dict) else None
    return int(value) if value is not None else None
