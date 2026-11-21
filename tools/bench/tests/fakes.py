"""Test doubles: a scripted reader on a virtual clock, and a paced reader on a real file."""

from __future__ import annotations

import os
import time
from collections.abc import Callable

from nzbvfs_bench.player import VirtualClock
from nzbvfs_bench.reader import FileReader


class ScriptedReader:
    """A reader on a virtual clock. Each call takes `latency` seconds (a number, or a
    function of the call index) and fails with the errno given in `faults` for that index.
    `log` holds (start time, offset, size) for every call, in order."""

    def __init__(
        self,
        clock: VirtualClock,
        size: int,
        latency: float | Callable[[int], float] = 0.0,
        faults: dict[int, int] | None = None,
    ) -> None:
        self.size = size
        self._clock = clock
        self._latency = latency
        self._faults = faults or {}
        self.log: list[tuple[float, int, int]] = []

    def pread(self, offset: int, size: int) -> bytes:
        index = len(self.log)
        self.log.append((self._clock.now(), offset, size))
        if callable(self._latency):
            self._clock.advance(self._latency(index))
        else:
            self._clock.advance(self._latency)
        if index in self._faults:
            code = self._faults[index]
            raise OSError(code, os.strerror(code))
        return bytes(max(0, min(size, self.size - offset)))

    def close(self) -> None:
        pass


class PacedReader(FileReader):
    """A real O_RDONLY file read through FileReader, throttled to `rate_bps` in real time."""

    def __init__(
        self,
        path: str,
        rate_bps: float,
        on_read: Callable[[], None] | None = None,
    ) -> None:
        super().__init__(path)
        self._rate_bps = rate_bps
        self._on_read = on_read

    def pread(self, offset: int, size: int) -> bytes:
        time.sleep(size / self._rate_bps)
        data = super().pread(offset, size)
        if self._on_read is not None:
            self._on_read()
        return data
