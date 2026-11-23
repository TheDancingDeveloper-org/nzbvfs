"""Swap an unplayable episode from Usenet to disk (WI-4452, design §3.4 and §4).

The cycle reads nzbvfs health. For a confirmed unplayable episode it first
asks sonarr-nzb for a replacement: the grab is marked failed (Sonarr blocklists
the release and searches again). For up to 48 hours the swap waits for a new
nzb file whose audit is healthy. If none arrives, the episode moves to disk:
the disk side monitors it, the nzb side unmonitors it, a search runs, and when
the disk file is imported the nzb file is deleted.

Every step is recorded in the state store before the next one starts, so a
restart resumes at the recorded step. A step that writes to Sonarr can crash
after the write and before the record. The next run repeats it, so each step
checks the Sonarr state first and does nothing it already did.

With ``ARR_SYNC_ALLOW_DISK_WRITES`` off the disk steps never run. Once the
re-grab window has passed, the cycle logs the disk move it would make and
leaves the nzb entry monitored: only sonarr-nzb acts, and sonarr-disk gets no
request at all.

Failing back (WI-4508): an episode sonarr-nzb cannot complete goes to the legacy
sonarr-disk without the 48 hour wait. Three triggers: the episode's grabs failed
completeness ``fallback_failures`` times, sonarr-nzb found no further release within
``fallback_no_release_hours`` of the last failure, or the auditor marked the library
member unrecoverable. The action is the disk move above (monitor and search on
sonarr-disk, unmonitor on sonarr-nzb) and goes through the same disk-write gate:
with ``ARR_SYNC_ALLOW_DISK_WRITES`` off the cycle only logs the plan.

A Sonarr or health error stops the rest of the cycle. Dry-run reads everything
and writes nothing, not to Sonarr and not to the state store.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from .errors import ArrSyncError, SwapError
from .health import STATE_HEALTHY, HealthSnapshot, Member, NzbvfsHealthClient
from .metrics import Metrics
from .ownership import series_key
from .sonarr import SonarrClient
from .state import ACTIVE, CANCELLED, DONE, SwapRow, SwapStore, log_fields, release_of

LOGGER = logging.getLogger(__name__)

DIRECTION = "to_disk"
FALLBACK = "fallback"
REASON_FAILED_GRABS = "failed_grabs"
REASON_NO_RELEASE = "no_release"
REASON_AUDITOR = "auditor_unrecoverable"
REGRAB_WINDOW_SECONDS = 48 * 3600
LOCK_SECONDS = 30 * 86400
SEARCH_RETRY_SECONDS = 24 * 3600

_GRABBED = {"grabbed", "1"}
_FAILED = {"downloadfailed", "4"}
# Steps that touch sonarr-disk. With disk writes off they are logged, never run.
_DISK_STEPS = frozenset({"disk_series", "disk_monitor", "disk_search", "disk_wait"})


@dataclass(frozen=True)
class SwapResult:
    started: int = 0
    completed: int = 0
    healed: int = 0
    tripped: bool = False


@dataclass(frozen=True)
class _Located:
    series: dict[str, Any]
    file: dict[str, Any]
    episode: dict[str, Any]


class SwapCycle:
    """One pass over the nzb side's unplayable titles and the open swaps."""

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
        disk_root_folder: str | None = None,
        disk_quality_profile_id: int | None = None,
        allow_disk_writes: bool = False,
        fallback_failures: int = 2,
        fallback_no_release_hours: int = 24,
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
        self.disk_root_folder = disk_root_folder
        self.disk_quality_profile_id = disk_quality_profile_id
        # ARR_SYNC_ALLOW_DISK_WRITES. Off by default; the disk client is gated the same way.
        self.allow_disk_writes = allow_disk_writes
        self.fallback_failures = fallback_failures
        self.fallback_no_release_hours = fallback_no_release_hours
        self.log = logger or LOGGER
        self.now = now
        self._outcomes: dict[str, int] = {}

    def run_cycle(self) -> SwapResult:
        snapshot = self.health.snapshot()
        if snapshot.tripped:
            self.log.warning("nzbvfs audit breaker is tripped; no swap acts this cycle")
            return SwapResult(tripped=True)

        nzb_series = self.nzb.list_series()
        self._outcomes = {}
        started = 0

        for row in [*self.store.active(DIRECTION), *self.store.active(FALLBACK)]:
            if not self.apply:
                self.log.info(
                    "dry-run would resume swap %s step=%s",
                    log_fields(row.key, row.season, row.episode, row.release),
                    row.step,
                )
                continue
            self._run_row(row, snapshot)

        for member in snapshot.confirmed_unplayable():
            if self._consider(member, nzb_series, snapshot):
                started += 1

        self._fallback_cycle(snapshot, nzb_series)

        return SwapResult(
            started=started,
            completed=self._outcomes.get("swapped", 0),
            healed=self._outcomes.get("healed", 0),
        )

    def _outcome(self, name: str) -> None:
        self._outcomes[name] = self._outcomes.get(name, 0) + 1
        self.metrics.increment("swaps_total", outcome=name)

    def _log_disk_plan(self, row: SwapRow) -> None:
        self.log.info(
            "disk writes off (ARR_SYNC_ALLOW_DISK_WRITES=false); would move to disk: "
            "add series to sonarr-disk unmonitored if absent, monitor the episode there, "
            "unmonitor it on sonarr-nzb, search; nzb entry stays %s",
            log_fields(row.key, row.season, row.episode, row.release),
        )

    # ---- fail back to the legacy sonarr-disk (WI-4508) --------------------

    def _fallback_cycle(self, snapshot: HealthSnapshot, nzb_series: list[dict[str, Any]]) -> None:
        seen: set[tuple[str, int, int]] = set()
        for member in snapshot.unrecoverable_members():
            located = self._locate(member.path, nzb_series)
            if located is None:
                self.log.info(
                    "unrecoverable title has no nzb episode, skipped path=%s", member.path
                )
                continue
            self._fail_back(
                located.series,
                located.episode,
                REASON_AUDITOR,
                int(located.file["id"]),
                member.release or release_of(member.path),
                seen,
                snapshot,
            )
        if not (self.fallback_failures or self.fallback_no_release_hours):
            return
        for series in nzb_series:
            if series.get("monitored") is False:
                continue
            for episode in self.nzb.list_episodes(int(series["id"])):
                if not episode.get("monitored") or episode.get("hasFile"):
                    continue
                history = self.nzb.list_episode_history(int(episode["id"]))
                reason = self._fallback_reason(history)
                if reason is not None:
                    self._fail_back(
                        series, episode, reason, 0, _release_name(history), seen, snapshot
                    )

    def _fallback_reason(self, history: list[dict[str, Any]]) -> str | None:
        failures = [item for item in history if _event(item) in _FAILED]
        if not failures:
            return None
        if self.fallback_failures and len(failures) >= self.fallback_failures:
            return REASON_FAILED_GRABS
        if not self.fallback_no_release_hours:
            return None
        last = max((_date(item) for item in failures if _date(item)), default=None)
        if last is None:
            return None
        grabbed_again = any(
            (when := _date(item)) is not None and when > last for item in _grab_records(history)
        )
        waited = self.now() - last.timestamp()
        if not grabbed_again and waited >= self.fallback_no_release_hours * 3600:
            return REASON_NO_RELEASE
        return None

    def _fail_back(
        self,
        series: dict[str, Any],
        episode: dict[str, Any],
        reason: str,
        file_id: int,
        release: str | None,
        seen: set[tuple[str, int, int]],
        snapshot: HealthSnapshot,
    ) -> None:
        key = series_key(series)
        season, number = _season_episode(episode)
        if (key, season, number) in seen:
            return
        seen.add((key, season, number))
        fields = log_fields(key, season, number, release)
        existing = self.store.get(key, season, number)
        if existing is not None and (
            existing.state == ACTIVE or (existing.direction == FALLBACK and existing.state == DONE)
        ):
            return
        if self.store.locked(key, season, number, self.now()):
            return
        if not self.apply or not self.allow_disk_writes:
            self.log.info(
                "would fail back to sonarr-disk reason=%s %s (%s)",
                reason,
                fields,
                "dry-run" if not self.apply else "ARR_SYNC_ALLOW_DISK_WRITES=false",
            )
            return
        now = self.now()
        if self.store.starts_today(FALLBACK, now) >= self.max_swaps_per_day:
            self.log.warning("daily cap reached; fail back deferred %s", fields)
            return
        self.store.count_start(FALLBACK, now)
        self.store.start(
            {
                "key": key,
                "season": season,
                "episode": number,
                "direction": FALLBACK,
                "step": "disk_series",
                "state": ACTIVE,
                "outcome": None,
                "nzb_series_id": int(series["id"]),
                "nzb_episode_id": int(episode["id"]),
                "original_file_id": file_id,
                "started_at": now,
                "updated_at": now,
                "release": release,
                "reason": reason,
            }
        )
        self.log.info("fail back started reason=%s %s", reason, fields)
        started = self.store.get(key, season, number)
        if started is not None:
            self._run_row(started, snapshot)

    # ---- start -----------------------------------------------------------

    def _consider(
        self,
        member: Member,
        nzb_series: list[dict[str, Any]],
        snapshot: HealthSnapshot,
    ) -> bool:
        located = self._locate(member.path, nzb_series)
        if located is None:
            self.log.info("unplayable title has no nzb episode, skipped path=%s", member.path)
            return False
        key = series_key(located.series)
        release = member.release or release_of(member.path)
        season, number = _season_episode(located.episode)
        existing = self.store.get(key, season, number)
        if existing is not None and existing.state == ACTIVE:
            return False
        if self.store.locked(key, season, number, self.now()):
            self.log.info(
                "swap locked after a recent swap %s",
                log_fields(key, season, number, release),
            )
            return False
        if not self.apply:
            self.log.info("dry-run would start swap %s", log_fields(key, season, number, release))
            return False

        grab = _newest(_grab_records(self.nzb.list_episode_history(int(located.episode["id"]))))
        now = self.now()
        self.store.start(
            {
                "key": key,
                "season": season,
                "episode": number,
                "direction": DIRECTION,
                "step": "regrab",
                "state": ACTIVE,
                "outcome": None,
                "nzb_series_id": int(located.series["id"]),
                "nzb_episode_id": int(located.episode["id"]),
                "original_file_id": int(located.file["id"]),
                "history_id": int(grab["id"]) if grab is not None else None,
                "regrab_at": None,
                "deadline": None,
                "disk_series_id": None,
                "disk_episode_id": None,
                "searched_at": None,
                "last_error": None,
                "started_at": now,
                "updated_at": now,
                "release": release,
            }
        )
        self.metrics.increment("swaps_total", outcome="started")
        self.log.info("swap started %s", log_fields(key, season, number, release))
        row = self.store.get(key, season, number)
        if row is not None:
            self._run_row(row, snapshot)
        return True

    # ---- advance -----------------------------------------------------------

    def _run_row(self, row: SwapRow, snapshot: HealthSnapshot) -> None:
        try:
            self._advance(row, snapshot)
        except ArrSyncError as error:
            self.store.update(row, self.now(), last_error=str(error))
            raise

    def _advance(self, row: SwapRow, snapshot: HealthSnapshot) -> None:
        current: SwapRow | None = row
        while current is not None and current.state == ACTIVE:
            nxt = self._step(current, snapshot)
            if nxt is None:
                return
            current = nxt

    def _step(self, row: SwapRow, snapshot: HealthSnapshot) -> SwapRow | None:
        """Run one step. Returns the row at its next step, or None to wait."""
        if row.step in _DISK_STEPS and not self.allow_disk_writes:
            # Also covers a flag turned off mid-swap: the row waits where it is.
            self._log_disk_plan(row)
            return None
        if row.step == "regrab":
            return self._regrab(row)
        if row.step == "regrab_wait":
            return self._regrab_wait(row, snapshot)
        if row.step == "disk_series":
            return self._disk_series(row)
        if row.step == "disk_monitor":
            return self._disk_monitor(row)
        if row.step == "nzb_unmonitor":
            return self._nzb_unmonitor(row)
        if row.step == "disk_search":
            return self._disk_search(row)
        if row.step == "disk_wait":
            return self._disk_wait(row)
        raise SwapError(f"unknown swap step {row.step!r}")

    def _set(self, row: SwapRow, **fields: Any) -> SwapRow:
        self.store.update(row, self.now(), **fields)
        updated = self.store.get(row.key, row.season, row.episode)
        if updated is None:
            raise SwapError("swap row vanished from the state store")
        return updated

    def _regrab(self, row: SwapRow) -> SwapRow:
        """Mark the grab failed so Sonarr blocklists it and searches again."""
        history = self.nzb.list_episode_history(row.nzb_episode_id)
        grab = _newest(_grab_records(history))
        if grab is None:
            self.nzb.search_episodes([row.nzb_episode_id])
        elif not _failed_since(history, grab):
            self.nzb.mark_grab_failed(int(grab["id"]))
        now = self.now()
        self.log.info(
            "regrab requested %s", log_fields(row.key, row.season, row.episode, row.release)
        )
        return self._set(
            row,
            step="regrab_wait",
            regrab_at=now,
            deadline=now + REGRAB_WINDOW_SECONDS,
            history_id=int(grab["id"]) if grab is not None else None,
        )

    def _regrab_wait(self, row: SwapRow, snapshot: HealthSnapshot) -> SwapRow | None:
        episode = _find_by_id(self.nzb.list_episodes(row.nzb_series_id), row.nzb_episode_id)
        if episode is None:
            self.log.warning(
                "nzb episode gone; swap cancelled %s",
                log_fields(row.key, row.season, row.episode, row.release),
            )
            self._outcome("cancelled")
            return self._set(row, state=CANCELLED, outcome="episode_gone")

        file_id = int(episode.get("episodeFileId") or 0)
        if episode.get("hasFile") and file_id and file_id != row.original_file_id:
            member = snapshot.get(self._file_path(row.nzb_series_id, file_id) or "")
            if (
                member is not None
                and member.state == STATE_HEALTHY
                and _checked_since(member, row.regrab_at)
            ):
                self._outcome("healed")
                self.log.info(
                    "swap healed by re-grab %s",
                    log_fields(row.key, row.season, row.episode, row.release),
                )
                return self._set(row, state=DONE, outcome="healed", step="done")

        if row.deadline is None or self.now() < row.deadline:
            return None

        if not self.allow_disk_writes:
            # Checked before the daily cap is spent: no disk move starts, so none is counted.
            self._log_disk_plan(row)
            return None

        now = self.now()
        if self.store.starts_today(DIRECTION, now) >= self.max_swaps_per_day:
            self.log.warning(
                "daily swap cap reached; swap deferred %s",
                log_fields(row.key, row.season, row.episode, row.release),
            )
            return None
        self.store.count_start(DIRECTION, now)
        self.log.info(
            "re-grab window expired; moving to disk %s",
            log_fields(row.key, row.season, row.episode, row.release),
        )
        return self._set(row, step="disk_series")

    def _disk_series(self, row: SwapRow) -> SwapRow:
        series = _find_series(self.disk.list_series(), row.key)
        if series is None:
            series = self._add_disk_series(row.key)
        return self._set(row, step="disk_monitor", disk_series_id=int(series["id"]))

    def _add_disk_series(self, key: str) -> dict[str, Any]:
        self.log.info("adding series to sonarr-disk key=%s unmonitored", key)
        return add_series(self.disk, key, self._root_folder_path(), self._quality_profile_id())

    def _root_folder_path(self) -> str:
        if self.disk_root_folder:
            return self.disk_root_folder
        roots = self.disk.list_root_folders()
        if not roots:
            raise SwapError("sonarr-disk has no root folder")
        return str(roots[0]["path"])

    def _quality_profile_id(self) -> int:
        if self.disk_quality_profile_id is not None:
            return self.disk_quality_profile_id
        profiles = self.disk.list_quality_profiles()
        if not profiles:
            raise SwapError("sonarr-disk has no quality profile")
        return int(profiles[0]["id"])

    def _disk_monitor(self, row: SwapRow) -> SwapRow:
        episode = _find_season_episode(
            self.disk.list_episodes(int(row.disk_series_id or 0)), row.season, row.episode
        )
        if episode is None:
            raise SwapError(f"sonarr-disk has no S{row.season:02d}E{row.episode:02d}")
        if not episode.get("monitored"):
            self.disk.set_episode_monitored(episode, True)
        return self._set(row, step="nzb_unmonitor", disk_episode_id=int(episode["id"]))

    def _nzb_unmonitor(self, row: SwapRow) -> SwapRow:
        episode = _find_by_id(self.nzb.list_episodes(row.nzb_series_id), row.nzb_episode_id)
        if episode is None:
            raise SwapError("nzb episode vanished before it was unmonitored")
        if episode.get("monitored"):
            self.nzb.set_episode_monitored(episode, False)
        return self._set(row, step="disk_search")

    def _disk_search(self, row: SwapRow) -> SwapRow:
        self.disk.search_episodes([int(row.disk_episode_id or 0)])
        self.log.info(
            "disk search started %s", log_fields(row.key, row.season, row.episode, row.release)
        )
        if row.direction == FALLBACK:
            self.metrics.increment("episodes_failed_back_total", reason=row.reason or "unknown")
            self.log.info(
                "failed back to sonarr-disk reason=%s %s",
                row.reason,
                log_fields(row.key, row.season, row.episode, row.release),
            )
            return self._set(row, state=DONE, outcome="failed_back", step="done")
        return self._set(row, step="disk_wait", searched_at=self.now())

    def _disk_wait(self, row: SwapRow) -> SwapRow | None:
        episode = _find_by_id(
            self.disk.list_episodes(int(row.disk_series_id or 0)), row.disk_episode_id
        )
        if episode is None:
            raise SwapError("sonarr-disk episode vanished while the swap waited")
        if not episode.get("hasFile"):
            now = self.now()
            if now - float(row.searched_at or 0) >= SEARCH_RETRY_SECONDS:
                self.disk.search_episodes([int(row.disk_episode_id or 0)])
                self._set(row, searched_at=now)
            self.log.info(
                "unplayable, no replacement yet %s; nzb entry stays",
                log_fields(row.key, row.season, row.episode, row.release),
            )
            return None

        nzb_episode = _find_by_id(self.nzb.list_episodes(row.nzb_series_id), row.nzb_episode_id)
        file_id = int(nzb_episode.get("episodeFileId") or 0) if nzb_episode else 0
        # A restart after the delete but before the record finds the file already gone.
        still_there = any(
            int(item["id"]) == file_id for item in self.nzb.list_episode_files(row.nzb_series_id)
        )
        if file_id and still_there:
            self.nzb.delete_episode_file(file_id)
        now = self.now()
        self.store.lock(row.key, row.season, row.episode, now + LOCK_SECONDS)
        self._outcome("swapped")
        self.log.info("swap complete %s", log_fields(row.key, row.season, row.episode, row.release))
        return self._set(row, state=DONE, outcome="swapped", step="done")

    # ---- lookups ----------------------------------------------------------

    def _locate(self, path: str, nzb_series: list[dict[str, Any]]) -> _Located | None:
        for series in nzb_series:
            root = str(series.get("path") or "").rstrip("/")
            if not root or not path.startswith(root + "/"):
                continue
            series_id = int(series["id"])
            file = next(
                (
                    item
                    for item in self.nzb.list_episode_files(series_id)
                    if item.get("path") == path
                ),
                None,
            )
            if file is None:
                return None
            episode = next(
                (
                    item
                    for item in self.nzb.list_episodes(series_id)
                    if int(item.get("episodeFileId") or 0) == int(file["id"])
                ),
                None,
            )
            if episode is None:
                return None
            return _Located(series=series, file=file, episode=episode)
        return None

    def _file_path(self, series_id: int, file_id: int) -> str | None:
        for item in self.nzb.list_episode_files(series_id):
            if int(item["id"]) == file_id:
                return str(item.get("path") or "")
        return None


def add_series(client: SonarrClient, key: str, root: str, profile: int) -> dict[str, Any]:
    """Add the series for a TVDB key from the instance's own lookup, unmonitored."""
    if not key.startswith("tvdb:"):
        raise SwapError(f"cannot add {key} to {client.instance.name}: no TVDB id")
    tvdb_id = key.removeprefix("tvdb:")
    matches = [item for item in client.lookup_series(key) if str(item.get("tvdbId", "")) == tvdb_id]
    if not matches:
        raise SwapError(f"{client.instance.name} lookup found no series for {key}")
    return client.add_series(dict(matches[0], rootFolderPath=root, qualityProfileId=profile))


def _season_episode(episode: dict[str, Any]) -> tuple[int, int]:
    return int(episode["seasonNumber"]), int(episode["episodeNumber"])


def _find_by_id(episodes: list[dict[str, Any]], episode_id: int | None) -> dict[str, Any] | None:
    for episode in episodes:
        if int(episode["id"]) == int(episode_id or 0):
            return episode
    return None


def _find_season_episode(
    episodes: list[dict[str, Any]], season: int, number: int
) -> dict[str, Any] | None:
    for episode in episodes:
        if _season_episode(episode) == (season, number):
            return episode
    return None


def _find_series(series: list[dict[str, Any]], key: str) -> dict[str, Any] | None:
    for item in series:
        if series_key(item) == key:
            return item
    return None


def _grab_records(history: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [item for item in history if _event(item) in _GRABBED]


def _newest(records: list[dict[str, Any]]) -> dict[str, Any] | None:
    """Sonarr returns history newest-first; take the newest by date to be safe."""
    if not records:
        return None
    return max(records, key=lambda item: _date(item) or datetime.min.replace(tzinfo=UTC))


def _failed_since(history: list[dict[str, Any]], grab: dict[str, Any]) -> bool:
    since = _date(grab)
    for item in history:
        if _event(item) not in _FAILED:
            continue
        when = _date(item)
        if since is None or when is None or when >= since:
            return True
    return False


def _release_name(history: list[dict[str, Any]]) -> str | None:
    grab = _newest(_grab_records(history))
    title = grab.get("sourceTitle") if grab is not None else None
    return str(title) if title else None


def _event(record: dict[str, Any]) -> str:
    return str(record.get("eventType", "")).lower()


def _date(record: dict[str, Any]) -> datetime | None:
    return _as_utc(record.get("date"))


def _checked_since(member: Member, since: float | None) -> bool:
    if member.checked_at is None or since is None:
        return False
    return _as_utc(member.checked_at) >= datetime.fromtimestamp(since, UTC)


def _as_utc(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value:
        try:
            parsed = datetime.fromisoformat(value)
        except ValueError:
            return None
    else:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
