"""Ownership planning and application.

Ownership is per episode. A series may exist on both Sonarr instances, and an
episode is monitored on exactly one of them: that instance owns it. Series
owner tags (``owner:disk`` / ``owner:nzb``) only say where new episodes start,
so they are set on series that exist on one side. A series on both sides keeps
its tags and is never deleted.

Planning is pure: it reads series, tags and, for series on both sides, their
episodes, and produces the actions a cycle needs. Applying an empty plan is a
no-op, so a second cycle against an already-resolved pair writes nothing.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from .errors import ArrSyncError
from .metrics import Metrics
from .sonarr import SonarrClient

LOGGER = logging.getLogger(__name__)

EpisodeLists = Mapping[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]]


class PlanningError(ArrSyncError):
    """The read snapshot cannot be reconciled safely."""


@dataclass(frozen=True)
class SharedSeries:
    """A series present on both instances. Its episodes decide ownership."""

    key: str
    title: str
    disk_id: int
    nzb_id: int
    disk_episode_files: int
    nzb_episode_files: int


@dataclass(frozen=True)
class Action:
    """A series owner-tag change on a series that exists on one side."""

    side: str
    key: str
    title: str
    series: dict[str, Any]
    add_tags: tuple[str, ...] = ()
    remove_tags: tuple[str, ...] = ()


@dataclass(frozen=True)
class EpisodeAction:
    """Unmonitor one side's copy of an episode monitored on both sides.

    ``owner`` is the instance that keeps the episode monitored: the disk
    instance when it holds a file, otherwise the nzb instance.
    """

    side: str
    owner: str
    key: str
    title: str
    season: int
    episode: int
    resource: dict[str, Any]


@dataclass(frozen=True)
class Plan:
    shared: tuple[SharedSeries, ...] = ()
    actions: tuple[Action, ...] = field(default_factory=tuple)
    episode_actions: tuple[EpisodeAction, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class CycleResult:
    shared: int
    actions: int
    tagged: int
    episodes_resolved: int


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
    episodes: EpisodeLists | None = None,
    probes: frozenset[int] = frozenset(),
) -> Plan:
    """Plan one cycle.

    ``episodes`` maps a series key to its (disk, nzb) episode lists; it is
    needed only for series on both sides. ``probes`` holds nzb episode ids that
    are probes (a disk episode checked by an nzb copy). A probe is monitored
    on nzb while disk keeps ownership, so it is never resolved here.
    """
    disk_by_key = _index(disk_series, "disk")
    nzb_by_key = _index(nzb_series, "nzb")
    disk_tag_ids = _tag_ids(disk_tags)
    nzb_tag_ids = _tag_ids(nzb_tags)
    episode_source: EpisodeLists = episodes or {}

    shared: list[SharedSeries] = []
    actions: list[Action] = []
    episode_actions: list[EpisodeAction] = []
    for key in sorted(disk_by_key.keys() | nzb_by_key.keys()):
        disk = disk_by_key.get(key)
        nzb = nzb_by_key.get(key)
        if disk is not None and nzb is not None:
            shared.append(
                SharedSeries(
                    key=key,
                    title=str(disk.get("title", nzb.get("title", ""))),
                    disk_id=int(disk["id"]),
                    nzb_id=int(nzb["id"]),
                    disk_episode_files=episode_file_count(disk),
                    nzb_episode_files=episode_file_count(nzb),
                )
            )
            disk_episodes, nzb_episodes = episode_source.get(key, ([], []))
            episode_actions.extend(
                _plan_episodes(
                    key,
                    str(disk.get("title", nzb.get("title", ""))),
                    disk_episodes,
                    nzb_episodes,
                    probes,
                )
            )
        elif disk is not None:
            actions.extend(_tag_actions("disk", disk, disk_tag_ids, tag_disk, tag_nzb))
        elif nzb is not None:
            actions.extend(_tag_actions("nzb", nzb, nzb_tag_ids, tag_nzb, tag_disk))
    return Plan(
        shared=tuple(shared),
        actions=tuple(actions),
        episode_actions=tuple(episode_actions),
    )


def _plan_episodes(
    key: str,
    title: str,
    disk_episodes: list[dict[str, Any]],
    nzb_episodes: list[dict[str, Any]],
    probes: frozenset[int],
) -> list[EpisodeAction]:
    disk_by_number = _index_episodes(disk_episodes)
    actions: list[EpisodeAction] = []
    for nzb_episode in sorted(nzb_episodes, key=_episode_number):
        disk_episode = disk_by_number.get(_episode_number(nzb_episode))
        if disk_episode is None:
            continue
        if not (disk_episode.get("monitored") and nzb_episode.get("monitored")):
            continue
        if int(nzb_episode["id"]) in probes:
            continue
        season, number = _episode_number(nzb_episode)
        if disk_episode.get("hasFile"):
            side, owner, resource = "nzb", "disk", nzb_episode
        else:
            side, owner, resource = "disk", "nzb", disk_episode
        actions.append(
            EpisodeAction(
                side=side,
                owner=owner,
                key=key,
                title=title,
                season=season,
                episode=number,
                resource=resource,
            )
        )
    return actions


def _episode_number(episode: dict[str, Any]) -> tuple[int, int]:
    return int(episode["seasonNumber"]), int(episode["episodeNumber"])


def _index_episodes(episodes: list[dict[str, Any]]) -> dict[tuple[int, int], dict[str, Any]]:
    indexed: dict[tuple[int, int], dict[str, Any]] = {}
    for episode in episodes:
        number = _episode_number(episode)
        if number in indexed:
            season, episode_number = number
            raise PlanningError(
                f"an instance lists S{season:02d}E{episode_number:02d} twice "
                f"(ids {indexed[number]['id']} and {episode['id']}); refusing to guess"
            )
        indexed[number] = episode
    return indexed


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
        probes: frozenset[int] = frozenset(),
        logger: logging.Logger | None = None,
    ) -> None:
        self.disk = disk
        self.nzb = nzb
        self.metrics = metrics
        self.tag_disk = tag_disk
        self.tag_nzb = tag_nzb
        self.apply = apply
        self.probes = probes
        self.log = logger or LOGGER

    def run_cycle(self) -> CycleResult:
        disk_series = self.disk.list_series()
        nzb_series = self.nzb.list_series()
        disk_tags = self.disk.list_tags()
        nzb_tags = self.nzb.list_tags()
        episodes = self._read_shared_episodes(disk_series, nzb_series)
        plan = plan_cycle(
            disk_series,
            nzb_series,
            disk_tags,
            nzb_tags,
            tag_disk=self.tag_disk,
            tag_nzb=self.tag_nzb,
            episodes=episodes,
            probes=self.probes,
        )

        for shared in plan.shared:
            self.metrics.increment("shared_series_total", pair="sonarr")
            self.log.info(
                "shared key=%s title=%s disk_id=%s nzb_id=%s disk_files=%s nzb_files=%s "
                "action=per-episode",
                shared.key,
                _log_text(shared.title),
                shared.disk_id,
                shared.nzb_id,
                shared.disk_episode_files,
                shared.nzb_episode_files,
            )

        if not self.apply:
            for action in plan.actions:
                self.metrics.increment("dry_run_actions_total", pair="sonarr")
                self.log.info(
                    "dry-run planned key=%s side=%s title=%s add=%s remove=%s",
                    action.key,
                    action.side,
                    _log_text(action.title),
                    _log_text(",".join(action.add_tags) or "-"),
                    _log_text(",".join(action.remove_tags) or "-"),
                )
            for episode in plan.episode_actions:
                self.metrics.increment("dry_run_actions_total", pair="sonarr")
                self.log.info(
                    "dry-run planned episode key=%s title=%s S%02dE%02d owner=%s unmonitor=%s",
                    episode.key,
                    _log_text(episode.title),
                    episode.season,
                    episode.episode,
                    episode.owner,
                    episode.side,
                )
            return CycleResult(
                shared=len(plan.shared),
                actions=len(plan.actions) + len(plan.episode_actions),
                tagged=0,
                episodes_resolved=0,
            )

        tagged = 0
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
            updated = _with_tag_changes(
                action.series,
                add=[tag_ids_by_side[action.side][label] for label in action.add_tags],
                remove=[tag_ids_by_side[action.side][label] for label in action.remove_tags],
            )
            if updated == action.series:
                continue
            client.update_series(updated)
            tagged += 1
            self.metrics.increment("series_tagged_total", pair="sonarr", side=action.side)
            self.log.info(
                "tag key=%s side=%s title=%s add=%s remove=%s",
                action.key,
                action.side,
                _log_text(action.title),
                _log_text(",".join(action.add_tags) or "-"),
                _log_text(",".join(action.remove_tags) or "-"),
            )

        resolved = 0
        for episode in plan.episode_actions:
            clients[episode.side].set_episode_monitored(episode.resource, False)
            resolved += 1
            self.metrics.increment("episodes_resolved_total", pair="sonarr", side=episode.side)
            self.log.info(
                "episode-resolved key=%s title=%s S%02dE%02d owner=%s unmonitor=%s",
                episode.key,
                _log_text(episode.title),
                episode.season,
                episode.episode,
                episode.owner,
                episode.side,
            )

        return CycleResult(
            shared=len(plan.shared),
            actions=len(plan.actions) + len(plan.episode_actions),
            tagged=tagged,
            episodes_resolved=resolved,
        )

    def _read_shared_episodes(
        self,
        disk_series: list[dict[str, Any]],
        nzb_series: list[dict[str, Any]],
    ) -> dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]]:
        """Read episodes for series on both sides. Reads only; no writes."""
        disk_ids = {series_key(item): int(item["id"]) for item in disk_series}
        nzb_ids = {series_key(item): int(item["id"]) for item in nzb_series}
        episodes: dict[str, tuple[list[dict[str, Any]], list[dict[str, Any]]]] = {}
        for key in sorted(disk_ids.keys() & nzb_ids.keys()):
            episodes[key] = (
                self.disk.list_episodes(disk_ids[key]),
                self.nzb.list_episodes(nzb_ids[key]),
            )
        return episodes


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


def _log_text(value: object) -> str:
    """Keep one log record on one line even when a title carries controls."""
    return " ".join(str(value).split())
