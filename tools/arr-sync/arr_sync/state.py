"""Durable swap state (``ARR_SYNC_STATE``, sqlite).

One row per episode holds its swap: the recorded step, the Sonarr ids the
steps need, and the grace deadline. A restart resumes at the recorded step.
``locks`` holds the 30-day hold after a swap, and ``swap_starts`` counts
disk swaps per UTC day for ``ARR_SYNC_MAX_SWAPS_PER_DAY``.

Writes happen only in apply mode; dry-run opens the store read-only in
spirit, because the swap cycle never calls a writer without ``apply``.
"""

from __future__ import annotations

import os
import sqlite3
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

SCHEMA = """
CREATE TABLE IF NOT EXISTS swaps (
    key TEXT NOT NULL,
    season INTEGER NOT NULL,
    episode INTEGER NOT NULL,
    direction TEXT NOT NULL,
    step TEXT NOT NULL,
    state TEXT NOT NULL,
    outcome TEXT,
    nzb_series_id INTEGER,
    nzb_episode_id INTEGER,
    original_file_id INTEGER,
    history_id INTEGER,
    regrab_at REAL,
    deadline REAL,
    disk_series_id INTEGER,
    disk_episode_id INTEGER,
    searched_at REAL,
    last_error TEXT,
    started_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    release TEXT,
    reason TEXT,
    PRIMARY KEY (key, season, episode)
);
CREATE TABLE IF NOT EXISTS locks (
    key TEXT NOT NULL,
    season INTEGER NOT NULL,
    episode INTEGER NOT NULL,
    locked_until REAL NOT NULL,
    PRIMARY KEY (key, season, episode)
);
CREATE TABLE IF NOT EXISTS swap_starts (
    day TEXT NOT NULL,
    direction TEXT NOT NULL,
    count INTEGER NOT NULL,
    PRIMARY KEY (day, direction)
);
"""

ACTIVE = "active"
DONE = "done"
CANCELLED = "cancelled"

# Columns added after the first release. An existing database gets them with ALTER TABLE.
_ADDED_COLUMNS = {"gates_at": "REAL", "swap_at": "REAL", "release": "TEXT", "reason": "TEXT"}

_SWAP_COLUMNS = (
    "key",
    "season",
    "episode",
    "direction",
    "step",
    "state",
    "outcome",
    "nzb_series_id",
    "nzb_episode_id",
    "original_file_id",
    "history_id",
    "regrab_at",
    "deadline",
    "disk_series_id",
    "disk_episode_id",
    "searched_at",
    "last_error",
    "started_at",
    "updated_at",
    "gates_at",
    "swap_at",
    "release",
    "reason",
)


@dataclass(frozen=True)
class SwapRow:
    key: str
    season: int
    episode: int
    direction: str
    step: str
    state: str
    outcome: str | None
    nzb_series_id: int
    nzb_episode_id: int
    original_file_id: int
    history_id: int | None
    regrab_at: float | None
    deadline: float | None
    disk_series_id: int | None
    disk_episode_id: int | None
    searched_at: float | None
    last_error: str | None
    started_at: float
    updated_at: float
    # Probe only (WI-4453): when every probe gate first passed.
    gates_at: float | None = None
    # Probe only (WI-4453): when the swap was let through by the recycle and cap check.
    # The delete waits for a healthy audit checked at or after this time.
    swap_at: float | None = None
    # The release the title belongs to: the directory nzbvfs reports. None until known.
    release: str | None = None
    # Fallback only (WI-4508): why the episode was failed back to the legacy Sonarr.
    reason: str | None = None


def day_of(now: float) -> str:
    return datetime.fromtimestamp(now, UTC).date().isoformat()


def release_of(path: str) -> str:
    """The release a title belongs to, from its path alone.

    Only the fallback: nzbvfs publishes the stored release name (WI-4486), and
    that is what the `release=` key uses. A season pack's file sits under a
    folder such as `Season 1`, so this guess is the directory above the file.
    """
    parts = [part for part in path.split("/") if part]
    return parts[-2] if len(parts) >= 2 else "download"


def log_fields(key: str, season: int, episode: int, release: str | None) -> str:
    """The `series= episode= release=` fields on a swap or probe log line."""
    return f"series={key} episode=S{season:02d}E{episode:02d} release={release or '-'}"


class SwapStore:
    """Open the swap state. Dry-run never creates or writes the file.

    With ``writable=False`` an existing file is opened read-only. A missing
    file reads as an empty store, held in memory, so nothing lands on disk.
    """

    def __init__(self, path: str, *, writable: bool = True) -> None:
        if writable:
            self._db = sqlite3.connect(path)
            self._db.executescript(SCHEMA)
            self._add_missing_columns()
        elif os.path.exists(path):
            self._db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        else:
            self._db = sqlite3.connect(":memory:")
            self._db.executescript(SCHEMA)
        self._db.row_factory = sqlite3.Row

    def close(self) -> None:
        self._db.close()

    def _add_missing_columns(self) -> None:
        present = {row[1] for row in self._db.execute("PRAGMA table_info(swaps)")}
        with self._db:
            for name, kind in _ADDED_COLUMNS.items():
                if name not in present:
                    self._db.execute(f"ALTER TABLE swaps ADD COLUMN {name} {kind}")
            if "swap_at" not in present:
                # Probes already past recycle_check predate swap_at. Their last write set the
                # step that follows it, so updated_at stands in; without it they would wait forever.
                self._db.execute(
                    "UPDATE swaps SET swap_at = updated_at WHERE swap_at IS NULL "
                    "AND direction = 'to_nzb' AND step IN "
                    "('swap_disk_unmonitor', 'swap_nzb_monitor', 'swap_delete')"
                )

    def get(self, key: str, season: int, episode: int) -> SwapRow | None:
        row = self._db.execute(
            "SELECT * FROM swaps WHERE key = ? AND season = ? AND episode = ?",
            (key, season, episode),
        ).fetchone()
        return _to_row(row) if row is not None else None

    def active(self, direction: str | None = None) -> list[SwapRow]:
        rows = self._db.execute(
            "SELECT * FROM swaps WHERE state = ? AND (? IS NULL OR direction = ?) "
            "ORDER BY started_at, key, season, episode",
            (ACTIVE, direction, direction),
        ).fetchall()
        return [_to_row(row) for row in rows]

    def probe_ids(self) -> frozenset[int]:
        """nzb episode ids of open probes. The pair planner leaves these monitored on both sides."""
        rows = self._db.execute(
            "SELECT nzb_episode_id FROM swaps WHERE state = ? AND direction = ? "
            "AND nzb_episode_id IS NOT NULL",
            (ACTIVE, "to_nzb"),
        ).fetchall()
        return frozenset(int(row[0]) for row in rows)

    def start(self, row: dict[str, Any]) -> None:
        """Record a new swap. The caller has checked that no active swap exists."""
        values = {column: row.get(column) for column in _SWAP_COLUMNS}
        placeholders = ", ".join("?" for _ in _SWAP_COLUMNS)
        columns = ", ".join(_SWAP_COLUMNS)
        with self._db:
            self._db.execute(
                f"INSERT OR REPLACE INTO swaps ({columns}) VALUES ({placeholders})",
                tuple(values[column] for column in _SWAP_COLUMNS),
            )

    def update(self, row: SwapRow, now: float, **fields: Any) -> None:
        unknown = set(fields) - set(_SWAP_COLUMNS)
        if unknown:
            raise ValueError(f"unknown swap columns: {sorted(unknown)}")
        assignments = ", ".join(f"{name} = ?" for name in fields)
        with self._db:
            self._db.execute(
                f"UPDATE swaps SET {assignments}, updated_at = ? "
                "WHERE key = ? AND season = ? AND episode = ?",
                (*fields.values(), now, row.key, row.season, row.episode),
            )

    def lock(self, key: str, season: int, episode: int, until: float) -> None:
        with self._db:
            self._db.execute(
                "INSERT OR REPLACE INTO locks (key, season, episode, locked_until) "
                "VALUES (?, ?, ?, ?)",
                (key, season, episode, until),
            )

    def locked(self, key: str, season: int, episode: int, now: float) -> bool:
        row = self._db.execute(
            "SELECT locked_until FROM locks WHERE key = ? AND season = ? AND episode = ?",
            (key, season, episode),
        ).fetchone()
        return row is not None and float(row["locked_until"]) > now

    def starts_today(self, direction: str, now: float) -> int:
        row = self._db.execute(
            "SELECT count FROM swap_starts WHERE day = ? AND direction = ?",
            (day_of(now), direction),
        ).fetchone()
        return int(row["count"]) if row is not None else 0

    def count_start(self, direction: str, now: float) -> None:
        with self._db:
            self._db.execute(
                "INSERT INTO swap_starts (day, direction, count) VALUES (?, ?, 1) "
                "ON CONFLICT (day, direction) DO UPDATE SET count = count + 1",
                (day_of(now), direction),
            )


def _to_row(row: sqlite3.Row) -> SwapRow:
    present = row.keys()
    # A read-only open of an older file has no gates_at column; it reads as unset.
    return SwapRow(
        **{column: (row[column] if column in present else None) for column in _SWAP_COLUMNS}
    )
