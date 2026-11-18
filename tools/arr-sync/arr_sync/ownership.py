"""Ownership planning and application.

Planning is pure: it reads two series lists and two tag lists and produces the
actions a cycle needs. Applying an empty plan is a no-op, so a second cycle
against an already-owned pair writes nothing.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from .errors import ArrSyncError
from .metrics import Metrics
from .sonarr import SonarrClient

LOGGER = logging.getLogger(__name__)


class PlanningError(ArrSyncError):
    """The read snapshot cannot be reconciled safely."""


@dataclass(frozen=True)
class Conflict:
    key: str
    title: str
    disk_id: int
    nzb_id: int
    disk_episode_files: int
    nzb_episode_files: int


@dataclass(frozen=True)
class Action:
    side: str
    key: str
    title: str
    series: dict[str, Any]
    add_tags: tuple[str, ...] = ()
    remove_tags: tuple[str, ...] = ()
    unmonitor: bool = False
    delete: bool = False
    conflict: bool = False


@dataclass(frozen=True)
class Plan:
    conflicts: tuple[Conflict, ...] = ()
    actions: tuple[Action, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class CycleResult:
    conflicts: int
    actions: int
    tagged: int
    removed: int


def series_key(series: dict[str, Any]) -> str:
    """Stable cross-instance identity: TVDB id, then slug, then local id."""
    tvdb_id = series.get("tvdbId")
    if tvdb_id:
        return f"tvdb:{tvdb_id}"
    slug = series.get("titleSlug")
    if slug:
        return f"slug:{slug}"
    return f"id:{series['id']}"


def episode_file_count(series: dict[str, Any]) -> int:
    statistics = series.get("statistics") or {}
    for value in (statistics.get("episodeFileCount"), series.get("episodeFileCount")):
        if isinstance(value, int):
            return value
    return 0


def plan_cycle(
    disk_series: list[dict[str, Any]],
    nzb_series: list[dict[str, Any]],
    disk_tags: list[dict[str, Any]],
    nzb_tags: list[dict[str, Any]],
    *,
    tag_disk: str,
    tag_nzb: str,
) -> Plan:
    disk_by_key = _index(disk_series, "disk")
    nzb_by_key = _index(nzb_series, "nzb")
    disk_tag_ids = _tag_ids(disk_tags)
    nzb_tag_ids = _tag_ids(nzb_tags)

    conflicts: list[Conflict] = []
    actions: list[Action] = []
    for key in sorted(disk_by_key.keys() | nzb_by_key.keys()):
        disk = disk_by_key.get(key)
        nzb = nzb_by_key.get(key)
        if disk is not None and nzb is not None:
            conflicts.append(
                Conflict(
                    key=key,
                    title=str(disk.get("title", nzb.get("title", ""))),
                    disk_id=int(disk["id"]),
                    nzb_id=int(nzb["id"]),
                    disk_episode_files=episode_file_count(disk),
                    nzb_episode_files=episode_file_count(nzb),
                )
            )
            actions.extend(
                _tag_actions("disk", disk, disk_tag_ids, tag_disk, tag_nzb, conflict=True)
            )
            if bool(nzb.get("monitored")):
                actions.append(
                    Action(
                        side="nzb",
                        key=key,
                        title=str(nzb.get("title", "")),
                        series=nzb,
                        unmonitor=True,
                        conflict=True,
                    )
                )
            actions.append(
                Action(
                    side="nzb",
                    key=key,
                    title=str(nzb.get("title", "")),
                    series=nzb,
                    delete=True,
                    conflict=True,
                )
            )
        elif disk is not None:
            actions.extend(
                _tag_actions("disk", disk, disk_tag_ids, tag_disk, tag_nzb, conflict=False)
            )
        elif nzb is not None:
            actions.extend(_tag_actions("nzb", nzb, nzb_tag_ids, tag_nzb, tag_disk, conflict=False))
    return Plan(conflicts=tuple(conflicts), actions=tuple(actions))


def _index(series: list[dict[str, Any]], side: str) -> dict[str, dict[str, Any]]:
    indexed: dict[str, dict[str, Any]] = {}
    for item in series:
        key = series_key(item)
        if key in indexed:
            raise PlanningError(
                f"{side} instance lists {key} twice (ids "
                f"{indexed[key]['id']} and {item['id']}); refusing to guess"
            )
        indexed[key] = item
    return indexed


def _tag_ids(tags: list[dict[str, Any]]) -> dict[str, int]:
    return {str(tag["label"]): int(tag["id"]) for tag in tags}


def _tag_actions(
    side: str,
    series: dict[str, Any],
    tag_ids: dict[str, int],
    owner_label: str,
    other_label: str,
    *,
    conflict: bool,
) -> list[Action]:
    current = {int(tag_id) for tag_id in series.get("tags") or []}
    add = (owner_label,) if tag_ids.get(owner_label) not in current else ()
    remove = (other_label,) if tag_ids.get(other_label) in current else ()
    if not add and not remove:
        return []
    return [
        Action(
            side=side,
            key=series_key(series),
            title=str(series.get("title", "")),
            series=series,
            add_tags=add,
            remove_tags=remove,
            conflict=conflict,
        )
    ]


class PairSyncer:
    """One Sonarr disk/nzb pair."""

    def __init__(
        self,
        disk: SonarrClient,
        nzb: SonarrClient,
        metrics: Metrics,
        *,
        tag_disk: str,
        tag_nzb: str,
        apply: bool,
        logger: logging.Logger | None = None,
    ) -> None:
        self.disk = disk
        self.nzb = nzb
        self.metrics = metrics
        self.tag_disk = tag_disk
        self.tag_nzb = tag_nzb
        self.apply = apply
        self.log = logger or LOGGER

    def run_cycle(self) -> CycleResult:
        disk_series = self.disk.list_series()
        nzb_series = self.nzb.list_series()
        disk_tags = self.disk.list_tags()
        nzb_tags = self.nzb.list_tags()
        plan = plan_cycle(
            disk_series,
            nzb_series,
            disk_tags,
            nzb_tags,
            tag_disk=self.tag_disk,
            tag_nzb=self.tag_nzb,
        )

        for conflict in plan.conflicts:
            self.metrics.increment("conflicts_total", pair="sonarr")
            self.log.warning(
                "conflict key=%s title=%s disk_id=%s nzb_id=%s disk_files=%s "
                "nzb_files=%s action=keep-disk remove=nzb deleteFiles=false",
                conflict.key,
                _log_text(conflict.title),
                conflict.disk_id,
                conflict.nzb_id,
                conflict.disk_episode_files,
                conflict.nzb_episode_files,
            )

        if not self.apply:
            for action in plan.actions:
                self.metrics.increment("dry_run_actions_total", pair="sonarr")
                if action.conflict:
                    continue
                self.log.info(
                    "dry-run planned key=%s side=%s title=%s add=%s remove=%s%s%s",
                    action.key,
                    action.side,
                    _log_text(action.title),
                    _log_text(",".join(action.add_tags) or "-"),
                    _log_text(",".join(action.remove_tags) or "-"),
                    " unmonitor=true" if action.unmonitor else "",
                    " deleteFiles=false" if action.delete else "",
                )
            return CycleResult(
                conflicts=len(plan.conflicts),
                actions=len(plan.actions),
                tagged=0,
                removed=0,
            )

        tagged = 0
        removed = 0
        tag_ids_by_side = {"disk": _tag_ids(disk_tags), "nzb": _tag_ids(nzb_tags)}
        clients = {"disk": self.disk, "nzb": self.nzb}
        needed = {
            side: {
                label for action in plan.actions if action.side == side for label in action.add_tags
            }
            for side in ("disk", "nzb")
        }
        for side, labels in needed.items():
            for label in sorted(labels):
                if label not in tag_ids_by_side[side]:
                    created = clients[side].create_tag(label)
                    tag_ids_by_side[side][label] = int(created["id"])
                    self.log.info("created tag side=%s label=%s", side, _log_text(label))

        for action in plan.actions:
            client = clients[action.side]
            if action.delete:
                if action.unmonitor:
                    self._update(client, _with_monitored(action.series, False))
                    self.metrics.increment(
                        "series_unmonitored_total", pair="sonarr", side=action.side
                    )
                    if not action.conflict:
                        self.log.info(
                            "unmonitor key=%s side=%s title=%s",
                            action.key,
                            action.side,
                            _log_text(action.title),
                        )
                client.delete_series(int(action.series["id"]), delete_files=False)
                removed += 1
                self.metrics.increment("series_removed_total", pair="sonarr", side=action.side)
                if not action.conflict:
                    self.log.info(
                        "delete key=%s side=%s title=%s deleteFiles=false",
                        action.key,
                        action.side,
                        _log_text(action.title),
                    )
                continue

            updated = _with_tag_changes(
                action.series,
                add=[tag_ids_by_side[action.side][label] for label in action.add_tags],
                remove=[tag_ids_by_side[action.side][label] for label in action.remove_tags],
            )
            if action.unmonitor:
                updated["monitored"] = False
            if updated == action.series:
                continue
            self._update(client, updated)
            if action.add_tags or action.remove_tags:
                tagged += 1
                self.metrics.increment("series_tagged_total", pair="sonarr", side=action.side)
                if not action.conflict:
                    self.log.info(
                        "tag key=%s side=%s title=%s add=%s remove=%s",
                        action.key,
                        action.side,
                        _log_text(action.title),
                        _log_text(",".join(action.add_tags) or "-"),
                        _log_text(",".join(action.remove_tags) or "-"),
                    )
            if action.unmonitor:
                self.metrics.increment("series_unmonitored_total", pair="sonarr", side=action.side)
                if not action.conflict:
                    self.log.info(
                        "unmonitor key=%s side=%s title=%s",
                        action.key,
                        action.side,
                        _log_text(action.title),
                    )

        return CycleResult(
            conflicts=len(plan.conflicts),
            actions=len(plan.actions),
            tagged=tagged,
            removed=removed,
        )

    def _update(self, client: SonarrClient, series: dict[str, Any]) -> None:
        client.update_series(series)


def _with_tag_changes(
    series: dict[str, Any], *, add: list[int], remove: list[int]
) -> dict[str, Any]:
    updated = dict(series)
    tags = [int(tag_id) for tag_id in series.get("tags") or []]
    for tag_id in remove:
        if tag_id in tags:
            tags.remove(tag_id)
    for tag_id in add:
        if tag_id not in tags:
            tags.append(tag_id)
    updated["tags"] = sorted(tags)
    return updated


def _with_monitored(series: dict[str, Any], monitored: bool) -> dict[str, Any]:
    updated = dict(series)
    updated["monitored"] = monitored
    return updated


def _log_text(value: object) -> str:
    """Keep one log record on one line even when a title carries controls."""
    return " ".join(str(value).split())
