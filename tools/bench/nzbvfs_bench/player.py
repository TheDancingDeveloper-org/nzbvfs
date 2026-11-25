"""Per-stream simulated player (design section 3.2).

A StreamPlayer drives one file from one thread. Its logic runs against an injected clock,
so the tests can drive it on a virtual timeline; the runner passes a real monotonic clock.
Underruns are computed from read start and end times, never by sleeping for a fixed period.

Model: buffered = fetched - played, in seconds of content. Playback advances only while
the phase is "playing". Phases: "startup" (read until startup_s is buffered), "playing"
(read while the buffer is under buffer_ahead_s), "stalled" (the buffer ran out; reads
continue until resume_s is buffered again).
"""

from __future__ import annotations

import errno
import math
import random
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Protocol

from nzbvfs_bench.ledger import merge_intervals
from nzbvfs_bench.reader import Reader
from nzbvfs_bench.safety import check_chunk

SEEK_KINDS = ("none", "scrub", "back", "back-random")
BACK_SEEK_S = 30.0
# back-random (WI-4444): a cold rewind. The stream starts `lead` bytes into its window and
# jumps back at random distances into the unread, uncached lead. Distances are in seconds
# of content: minutes to tens of minutes, beyond the 4 GiB cache.
BACK_RANDOM_MIN_S = 120.0
BACK_RANDOM_MAX_S = 1800.0
BACK_RANDOM_SEEKS = (2, 3)
BACK_RANDOM_WINDOW = (0.3, 0.8)
SCRUB_SEEK_COUNTS = (2, 3)
SCRUB_WINDOW = (0.2, 0.8)
MAX_CONSECUTIVE_FAILURES = 5
SLEEP_SLICE_S = 0.05
MIN_SLEEP_S = 0.001
UNREAD_TRIES = 64
MOUNT_LOST_ERRNO = errno.ENOTCONN


class Clock(Protocol):
    def now(self) -> float: ...

    def sleep(self, seconds: float) -> None: ...


class RealClock:
    """The monotonic wall clock."""

    def now(self) -> float:
        return time.monotonic()

    def sleep(self, seconds: float) -> None:
        if seconds > 0:
            time.sleep(seconds)


class VirtualClock:
    """A timeline that moves only when something advances it. Used by the tests."""

    def __init__(self, start: float = 0.0) -> None:
        self._now = start

    def now(self) -> float:
        return self._now

    def sleep(self, seconds: float) -> None:
        self.advance(seconds)

    def advance(self, seconds: float) -> None:
        if seconds > 0:
            self._now += seconds


class MountLost(Exception):
    """The FUSE mount went away under the run (ENOTCONN). The run is aborted, exit code 3."""


@dataclass(frozen=True)
class PlayConfig:
    """Playback model for one stream. Rates are bytes per second; times are seconds."""

    bitrate_bps: float
    duration_s: float
    chunk_bytes: int = 1024 * 1024
    buffer_ahead_s: float = 30.0
    startup_s: float = 4.0
    resume_s: float = 2.0
    seek: str = "none"
    seed: int = 0
    back_min_s: float = BACK_RANDOM_MIN_S
    back_max_s: float = BACK_RANDOM_MAX_S

    def __post_init__(self) -> None:
        if self.bitrate_bps <= 0:
            raise ValueError("bitrate must be positive")
        if self.duration_s <= 0:
            raise ValueError("duration must be positive")
        if self.startup_s <= 0 or self.resume_s <= 0:
            raise ValueError("startup and resume must be positive")
        if self.buffer_ahead_s <= self.resume_s:
            raise ValueError("buffer-ahead must be larger than resume")
        if self.seek not in SEEK_KINDS:
            raise ValueError(f"seek must be one of {', '.join(SEEK_KINDS)}")
        if not 0 < self.back_min_s <= self.back_max_s:
            raise ValueError("back-random needs 0 < back_min_s <= back_max_s")
        check_chunk(self.chunk_bytes)

    def lead_bytes_for(self, bitrate_bps: float) -> int:
        """Unread bytes reserved ahead of the start for back-random seeks, at this stream's
        bitrate; 0 for the other modes. The ledger window grows by this much."""
        if self.seek != "back-random":
            return 0
        return int(self.back_max_s * bitrate_bps)


@dataclass(frozen=True)
class Underrun:
    at_s: float
    duration_s: float


@dataclass
class SeekEvent:
    kind: str
    at_s: float
    from_offset: int
    to_offset: int
    latency_s: float | None = None
    # Seconds of content between the jump's origin and its target (back seeks only).
    distance_s: float | None = None
    # Stalls that began between this seek and the next one (or the end of the run).
    underruns_after: int = 0
    underrun_s_after: float = 0.0


@dataclass
class StreamResult:
    path: str
    file_size: int
    bitrate_bps: float
    start_offset: int = 0
    elapsed_s: float = 0.0
    played_s: float = 0.0
    ttfb_s: float | None = None
    startup_s: float | None = None
    latencies_s: list[float] = field(default_factory=list)
    reads: int = 0
    bytes_read: int = 0
    underruns: list[Underrun] = field(default_factory=list)
    seeks: list[SeekEvent] = field(default_factory=list)
    errors: dict[str, int] = field(default_factory=dict)
    failure: str | None = None
    aborted: bool = False
    # The cold-offset window [start, end) the stream was confined to, when it had one (§3.4).
    window: tuple[int, int] | None = None
    # True when the reserved window was cut to the file's 2-98 % span (the report flags it).
    window_cut: bool = False
    # Byte ranges actually read, merged: one entry per range, never one per chunk.
    read_ranges: list[tuple[int, int]] = field(default_factory=list)

    @property
    def underrun_s(self) -> float:
        return sum(u.duration_s for u in self.underruns)

    @property
    def verdict(self) -> str:
        if self.failure is not None or self.underruns:
            return "fail"
        if self.aborted:
            return "aborted"
        return "pass"


class StreamPlayer:
    """Plays one file: startup burst, steady buffer, exact underrun accounting, seeks."""

    def __init__(
        self,
        reader: Reader,
        path: str,
        config: PlayConfig,
        *,
        clock: Clock,
        stop: Callable[[], bool] | None = None,
        window: tuple[int, int] | None = None,
        window_cut: bool = False,
    ) -> None:
        if reader.size <= 0:
            raise ValueError(f"{path} is empty; there is nothing to play")
        if window is None:
            base, limit = 0, reader.size
        else:
            base, limit = window
            if not 0 <= base < limit <= reader.size:
                raise ValueError(f"window {window} is outside {path}")
        self._reader = reader
        self._cfg = config
        self._clock = clock
        self._stop = stop
        self._rng = random.Random(config.seed)
        self._bps = config.bitrate_bps
        # Every read and seek stays in [base, limit): the whole file, or the reserved window.
        self._base = base
        self._limit = limit
        self._chunks = max(1, math.ceil((limit - base) / config.chunk_bytes))
        self._read_chunks: set[int] = set()
        self.result = StreamResult(
            path=path,
            file_size=reader.size,
            bitrate_bps=config.bitrate_bps,
            start_offset=base,
            window=None if window is None else (base, limit),
            window_cut=window_cut,
        )
        self._phase = "startup"
        self._fetched_s = 0.0
        self._played_s = 0.0
        self._stall_at = 0.0
        self._t0 = 0.0
        self._t = 0.0
        self._phase_started = 0.0
        # back-random: playback starts after an unread lead the seeks can jump back into.
        self._play_start = base
        if config.seek == "back-random":
            lead = min(config.lead_bytes_for(self._bps), (limit - base) // 2)
            self._play_start = base + lead // config.chunk_bytes * config.chunk_bytes
        self._offset = self._play_start
        self.result.start_offset = self._play_start
        self._consecutive = 0
        self._seek_plan: list[tuple[float, str]] = []
        self._pending_seek: SeekEvent | None = None

    # ----- public -------------------------------------------------------------------

    def run(self) -> StreamResult:
        """Play until the duration ends, a stop is requested, or the stream fails."""
        self._t0 = self._t = self._phase_started = self._clock.now()
        self._seek_plan = self._plan_seeks()
        try:
            self._loop()
        except MountLost:
            self.result.aborted = True
            self._finish()
            raise
        self._finish()
        return self.result

    def snapshot(self) -> dict[str, object]:
        """A point-in-time view for the 10-second streams.jsonl writer."""
        result = self.result
        return {
            "file": result.path,
            "phase": self._phase,
            "reads": result.reads,
            "bytes": result.bytes_read,
            "underruns": len(result.underruns),
            "underrun_s": round(result.underrun_s, 3),
            "errors": dict(result.errors),
        }

    # ----- main loop ----------------------------------------------------------------

    def _loop(self) -> None:
        duration = self._cfg.duration_s
        while True:
            now = self._clock.now()
            self._advance(now)
            elapsed = now - self._t0
            if self._stop_requested():
                self.result.aborted = True
                return
            if elapsed >= duration or self.result.failure is not None:
                return
            if self._seek_plan and elapsed >= self._seek_plan[0][0]:
                _, kind = self._seek_plan.pop(0)
                self._seek(kind, elapsed)
                continue
            buffered = self._buffer_s()
            if self._phase == "playing" and buffered > self._cfg.buffer_ahead_s:
                wait = min(buffered - self._cfg.buffer_ahead_s, duration - elapsed)
                if self._seek_plan:
                    wait = min(wait, self._seek_plan[0][0] - elapsed)
                # A wait below the clock's resolution would never move time on: sleep a floor.
                self._sleep(max(wait, MIN_SLEEP_S))
                continue
            self._read_once(now)

    def _finish(self) -> None:
        now = self._clock.now()
        self._advance(now)
        result = self.result
        result.elapsed_s = now - self._t0
        if self._phase == "stalled":
            result.underruns.append(
                Underrun(at_s=self._stall_at - self._t0, duration_s=now - self._stall_at)
            )
        self._attribute_underruns()
        if result.startup_s is None and not result.aborted and result.failure is None:
            result.failure = "startup never completed"

    def _attribute_underruns(self) -> None:
        """Charge each stall to the seek it follows, so a seek reports its own aftermath."""
        seeks = self.result.seeks
        for index, seek in enumerate(seeks):
            end = seeks[index + 1].at_s if index + 1 < len(seeks) else float("inf")
            hits = [u for u in self.result.underruns if seek.at_s <= u.at_s < end]
            seek.underruns_after = len(hits)
            seek.underrun_s_after = sum(u.duration_s for u in hits)

    # ----- playback model -----------------------------------------------------------

    def _buffer_s(self) -> float:
        return self._fetched_s - self._played_s

    def _advance(self, now: float) -> None:
        """Move playback forward to `now`; if the buffer runs out, the stall starts there."""
        if self._phase == "playing":
            buffered = max(0.0, self._buffer_s())
            elapsed = now - self._t
            step = min(elapsed, buffered)
            self._played_s += step
            self.result.played_s += step
            if elapsed >= buffered:
                self._phase = "stalled"
                self._stall_at = self._t + buffered
        self._t = now

    def _on_data(self, end: float) -> None:
        buffered = self._buffer_s()
        if self._phase == "startup" and buffered >= self._cfg.startup_s:
            self._start_playing(end)
        elif self._phase == "stalled" and buffered >= self._cfg.resume_s:
            self.result.underruns.append(
                Underrun(at_s=self._stall_at - self._t0, duration_s=end - self._stall_at)
            )
            self._phase = "playing"

    def _start_playing(self, end: float) -> None:
        self._phase = "playing"
        latency = end - self._phase_started
        if self._pending_seek is None:
            self.result.startup_s = latency
        else:
            self._pending_seek.latency_s = latency
            self._pending_seek = None

    # ----- reads --------------------------------------------------------------------

    def _read_once(self, start: float) -> None:
        if self._offset >= self._limit:
            self._offset = self._wrap_offset()
            return
        offset = self._offset
        size = min(self._cfg.chunk_bytes, self._limit - offset)
        data = self._attempt(offset, size)
        end = self._clock.now()
        self._advance(end)
        if data is None:
            # The chunk is lost: its bytes never reach the buffer, and the offset moves on.
            self._offset = offset + size
            self._miss()
            return
        if not data:
            self._offset = self._unread_offset()
            self._miss()
            return
        result = self.result
        result.reads += 1
        result.bytes_read += len(data)
        latency = end - start
        result.latencies_s.append(latency)
        if result.ttfb_s is None:
            result.ttfb_s = latency
        self._read_chunks.add((offset - self._base) // self._cfg.chunk_bytes)
        result.read_ranges = merge_intervals([*result.read_ranges, (offset, offset + len(data))])
        self._offset = offset + len(data)
        self._consecutive = 0
        self._fetched_s += len(data) / self._bps
        self._on_data(end)

    def _attempt(self, offset: int, size: int) -> bytes | None:
        """One logical read. EAGAIN is retried once; any other errno skips the chunk."""
        for _ in range(2):
            try:
                return self._reader.pread(offset, size)
            except OSError as exc:
                name = errno.errorcode.get(exc.errno or 0, "EUNKNOWN")
                self.result.errors[name] = self.result.errors.get(name, 0) + 1
                if exc.errno == MOUNT_LOST_ERRNO:
                    raise MountLost(f"read at offset {offset} failed: {exc}") from exc
                if exc.errno != errno.EAGAIN:
                    return None
        return None

    def _miss(self) -> None:
        self._consecutive += 1
        if self._consecutive >= MAX_CONSECUTIVE_FAILURES and self.result.failure is None:
            self.result.failure = f"{MAX_CONSECUTIVE_FAILURES} consecutive failed reads"

    # ----- seeks --------------------------------------------------------------------

    def _plan_seeks(self) -> list[tuple[float, str]]:
        duration = self._cfg.duration_s
        if self._cfg.seek == "scrub":
            count = self._rng.randint(*SCRUB_SEEK_COUNTS)
            low, high = SCRUB_WINDOW
            times = sorted(self._rng.uniform(low, high) * duration for _ in range(count))
            return [(when, "scrub") for when in times]
        if self._cfg.seek == "back":
            return [(0.5 * duration, "back")]
        if self._cfg.seek == "back-random":
            count = self._rng.randint(*BACK_RANDOM_SEEKS)
            low, high = BACK_RANDOM_WINDOW
            times = sorted(self._rng.uniform(low, high) * duration for _ in range(count))
            return [(when, "back-random") for when in times]
        return []

    def _seek(self, kind: str, elapsed: float) -> None:
        """A seek is a user action: the buffer is discarded and startup is measured again."""
        chunk = self._cfg.chunk_bytes
        from_offset = self._offset
        if kind == "back":
            back = int(BACK_SEEK_S * self._bps)
            behind = max(self._base, from_offset - back) - self._base
            target = self._base + behind // chunk * chunk
        elif kind == "back-random":
            target = self._cold_back_target(from_offset)
        else:
            target = self._unread_offset()
        event = SeekEvent(kind=kind, at_s=elapsed, from_offset=from_offset, to_offset=target)
        if kind == "back-random":
            event.distance_s = (from_offset - target) / self._bps
        self.result.seeks.append(event)
        self._pending_seek = event
        self._offset = target
        self._fetched_s = 0.0
        self._played_s = 0.0
        self._phase = "startup"
        self._phase_started = self._t

    def _cold_back_target(self, from_offset: int) -> int:
        """A chunk-aligned offset 120 s to 1800 s of content behind `from_offset`, inside the
        unread lead [base, play_start). If the lead is shorter than the drawn distance, or that
        chunk was already read, the nearest unread chunk below is used; with none left the seek
        falls back to the lead's first chunk. Never inside the already-read range."""
        chunk = self._cfg.chunk_bytes
        lead_chunks = (self._play_start - self._base) // chunk
        if lead_chunks <= 0:
            return self._base
        distance = int(self._rng.uniform(self._cfg.back_min_s, self._cfg.back_max_s) * self._bps)
        wanted = (from_offset - distance - self._base) // chunk
        index = min(max(wanted, 0), lead_chunks - 1)
        for candidate in [*range(index, -1, -1), *range(index + 1, lead_chunks)]:
            if candidate not in self._read_chunks:
                return self._base + candidate * chunk
        return self._base

    def _wrap_offset(self) -> int:
        """Where a read goes once it reaches the end of its range: back to the window start
        when the stream has one (so it never leaves the reservation), else a fresh offset."""
        if self.result.window is not None:
            return self._base
        return self._unread_offset()

    def _unread_offset(self) -> int:
        """A random chunk-aligned offset inside the range, not read yet. The harness never
        re-reads for choice. Always inside [base, limit)."""
        for _ in range(UNREAD_TRIES):
            index = self._rng.randrange(self._chunks)
            if index not in self._read_chunks:
                return self._base + index * self._cfg.chunk_bytes
        return self._base

    # ----- waiting ------------------------------------------------------------------

    def _sleep(self, seconds: float) -> None:
        """Sleep in short slices so a stop request is noticed promptly."""
        remaining = seconds
        while remaining > 0 and not self._stop_requested():
            step = min(remaining, SLEEP_SLICE_S)
            self._clock.sleep(step)
            remaining -= step

    def _stop_requested(self) -> bool:
        return self._stop is not None and self._stop()
