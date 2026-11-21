"""The cold-offset ledger (design section 3.4).

Every stream reserves a window of its file before the run reads it: the bytes the stream
can need, the duration times the bitrate times 1.1, plus 64 MiB of prefetch overshoot. Later
runs never reserve bytes already reserved, and never the first or last 2 % of a file, which
is where a player warms the head and the tail. The ledger is written before any read, and
a run holds an exclusive ``flock`` on the lock file for its whole length.

The harness never wipes the cache: the ledger is how a run stays cold.
"""

from __future__ import annotations

import fcntl
import json
import math
import os
import random
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

LEDGER_SCHEMA = "nzbvfs-bench/ledger"
LEDGER_SCHEMA_VERSION = 1
HEAD_FRACTION = 0.02
TAIL_FRACTION = 0.98
OVERSHOOT_BYTES = 64 * 1024 * 1024
PLAN_FACTOR = 1.1


class LedgerError(ValueError):
    """The ledger cannot be read or used (exit code 2)."""


class LedgerBusy(LedgerError):
    """Another run holds the ledger lock (exit code 2)."""


def window_bytes(duration_s: float, bitrate_bps: float) -> int:
    """The bytes one stream may need: duration x bitrate x 1.1, plus the prefetch overshoot."""
    return int(duration_s * bitrate_bps * PLAN_FACTOR) + OVERSHOOT_BYTES


def allowed_span(size: int) -> tuple[int, int]:
    """The part of a file that cold reads may use: [2 %, 98 %) of its length."""
    return math.ceil(size * HEAD_FRACTION), math.floor(size * TAIL_FRACTION)


@dataclass(frozen=True)
class Span:
    start: int
    end: int
    run_id: str | None = None


@dataclass(frozen=True)
class Reservation:
    start: int
    length: int
    # True when the window was longer than the allowed span and was cut to it (§3.4).
    cut: bool = False


@dataclass
class _FileEntry:
    size: int
    spans: list[Span] = field(default_factory=list)
    # Byte ranges the runs actually read (merged per stream), so later runs never reserve them.
    reads: list[Span] = field(default_factory=list)


def merge_intervals(intervals: Iterable[tuple[int, int]]) -> list[tuple[int, int]]:
    """Sorted, non-overlapping, non-touching [start, end) intervals covering the same bytes."""
    merged: list[tuple[int, int]] = []
    for start, end in sorted(intervals):
        if end <= start:
            continue
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def _subtract(free: list[tuple[int, int]], taken: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Interval subtraction: the parts of `free` that no `taken` interval covers."""
    result = free
    for taken_start, taken_end in taken:
        remaining: list[tuple[int, int]] = []
        for start, end in result:
            if taken_end <= start or taken_start >= end:
                remaining.append((start, end))
                continue
            if start < taken_start:
                remaining.append((start, taken_start))
            if taken_end < end:
                remaining.append((taken_end, end))
        result = remaining
    return result


class Ledger:
    """Reserved byte ranges per file. Load it, reserve in memory, then save before reading."""

    def __init__(self, path: Path, files: dict[str, _FileEntry] | None = None) -> None:
        self.path = path
        self._files: dict[str, _FileEntry] = files or {}

    @classmethod
    def load(cls, path: Path) -> Ledger:
        if not path.exists():
            return cls(path)
        try:
            data: Any = json.loads(path.read_text(encoding="utf-8"))
            if data.get("schema") != LEDGER_SCHEMA:
                raise LedgerError(f"{path} is not a bench ledger")
            files = {
                name: _FileEntry(
                    size=int(entry["size"]),
                    spans=[
                        Span(int(s["start"]), int(s["end"]), s.get("run_id"))
                        for s in entry["reserved"]
                    ],
                    reads=[
                        Span(int(s["start"]), int(s["end"]), s.get("run_id"))
                        for s in entry.get("read", [])
                    ],
                )
                for name, entry in data["files"].items()
            }
        except LedgerError:
            raise
        except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
            raise LedgerError(f"{path} cannot be read ({exc}); move it aside") from exc
        return cls(path, files)

    def spans(self, path: str, size: int) -> list[Span]:
        """Reserved spans for a file. A file whose size changed has no valid spans."""
        entry = self._files.get(path)
        if entry is None or entry.size != size:
            return []
        return list(entry.spans)

    def _taken(self, path: str, size: int) -> list[tuple[int, int]]:
        """Every byte range a run has reserved or read for this file."""
        entry = self._files.get(path)
        if entry is None or entry.size != size:
            return []
        return [(span.start, span.end) for span in [*entry.spans, *entry.reads]]

    def free_segments(self, path: str, size: int) -> list[tuple[int, int]]:
        lo, hi = allowed_span(size)
        if hi <= lo:
            return []
        return _subtract([(lo, hi)], self._taken(path, size))

    def room_bytes(self, path: str, size: int) -> int:
        """Bytes of the allowed part of a file that no reservation covers."""
        return sum(end - start for start, end in self.free_segments(path, size))

    def reserve(
        self,
        path: str,
        size: int,
        window: int,
        rng: random.Random,
        run_id: str | None = None,
    ) -> Reservation | None:
        """Reserve a seeded window in the allowed, unreserved part of a file.

        Returns None when no free run is long enough. A window longer than the allowed part
        is cut to that part, so a small file still gives one cold read span.
        """
        lo, hi = allowed_span(size)
        if hi <= lo:
            return None
        length = min(window, hi - lo)
        viable = [(a, b) for a, b in self.free_segments(path, size) if b - a >= length]
        if not viable:
            return None
        seg_start, seg_end = rng.choice(viable)
        start = rng.randint(seg_start, seg_end - length)
        self._entry(path, size).spans.append(Span(start, start + length, run_id))
        return Reservation(start=start, length=length, cut=length < window)

    def files(self) -> list[str]:
        return sorted(self._files)

    def summary(self) -> dict[str, Any]:
        """Counts for `ledger show`: files, reserved windows, read ranges and bytes reserved."""
        entries = list(self._files.values())
        return {
            "files": len(entries),
            "reserved": sum(len(entry.spans) for entry in entries),
            "read": sum(len(entry.reads) for entry in entries),
            "reserved_bytes": sum(s.end - s.start for e in entries for s in e.spans),
            "read_bytes": sum(s.end - s.start for e in entries for s in e.reads),
        }

    def drop(self, path: str) -> bool:
        """Forget every reservation and read range of one file. True when it had any."""
        return self._files.pop(path, None) is not None

    def prune(self, keep: Callable[[str, int], bool]) -> list[str]:
        """Drop the files `keep(path, size)` rejects, such as ones gone from the mount.

        Returns the dropped paths, sorted. A file whose size changed is not pruned here: its
        saved ranges are already ignored by `spans`, `_taken` and `_entry`.
        """
        dropped = sorted(name for name, entry in self._files.items() if not keep(name, entry.size))
        for name in dropped:
            del self._files[name]
        return dropped

    def clear(self) -> int:
        """Forget every file. Returns how many files were dropped."""
        count = len(self._files)
        self._files = {}
        return count

    def record_reads(
        self,
        path: str,
        size: int,
        ranges: Iterable[tuple[int, int]],
        run_id: str | None = None,
    ) -> None:
        """Record the byte ranges one stream actually read, merged: one entry per range."""
        merged = merge_intervals(ranges)
        if merged:
            self._entry(path, size).reads.extend(Span(start, end, run_id) for start, end in merged)

    def _entry(self, path: str, size: int) -> _FileEntry:
        entry = self._files.get(path)
        if entry is None or entry.size != size:
            entry = _FileEntry(size=size)
            self._files[path] = entry
        return entry

    def save(self) -> None:
        """Write the ledger atomically. Called before any read of the run, and again at its end."""
        body = {
            "schema": LEDGER_SCHEMA,
            "schema_version": LEDGER_SCHEMA_VERSION,
            "updated_at": datetime.now(UTC).isoformat(),
            "files": {
                name: {
                    "size": entry.size,
                    "reserved": [
                        {"start": s.start, "end": s.end, "run_id": s.run_id} for s in entry.spans
                    ],
                    "read": [
                        {"start": s.start, "end": s.end, "run_id": s.run_id} for s in entry.reads
                    ],
                }
                for name, entry in sorted(self._files.items())
            },
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_name(self.path.name + ".tmp")
        temporary.write_text(json.dumps(body, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        os.replace(temporary, self.path)


def backup_ledger(path: Path, now: datetime | None = None) -> Path:
    """Copy the ledger to ``<name>.bak-<UTC stamp>`` beside it and return that path.

    A ledger that does not exist has nothing to back up: that is a LedgerError, so a reset
    never claims to have saved something it did not.
    """
    if not path.is_file():
        raise LedgerError(f"no ledger at {path}; nothing to back up")
    stamp = (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%SZ")
    target = path.with_name(f"{path.name}.bak-{stamp}")
    if target.exists():
        raise LedgerError(f"{target} already exists; try again in a second")
    temporary = target.with_name(target.name + ".tmp")
    temporary.write_bytes(path.read_bytes())
    os.replace(temporary, target)
    return target


@contextmanager
def ledger_lock(lock_path: Path) -> Iterator[None]:
    """Hold an exclusive, non-blocking flock for the duration: one run at a time."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = lock_path.open("a+", encoding="utf-8")
    try:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise LedgerBusy(f"another run holds {lock_path}; wait for it to finish") from exc
        yield
    finally:
        handle.close()  # closing the descriptor releases the flock
