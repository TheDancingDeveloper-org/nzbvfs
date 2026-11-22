"""The `sequential-unpaced` pattern: a dd-like cold read with no pacing (WI-4485, item 1).

The paced player (player.py) reads at the content bitrate, so it cannot show a read path
that is slow per block. This pattern reads one range back to back, one block after another,
as fast as the mount returns it, then measures random seeks on the same file. Reads go
through `pread` only, the same read-only reader the rest of the harness uses.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from nzbvfs_bench.reader import Reader
from nzbvfs_bench.safety import SafetyError
from nzbvfs_bench.stats import latency_summary, throughput_mbps

SEQUENTIAL_UNPACED = "sequential-unpaced"
PACED = "paced"
PATTERNS = (PACED, SEQUENTIAL_UNPACED)

MIN_BLOCK_BYTES = 128 * 1024
MAX_BLOCK_BYTES = 1024 * 1024
# A seek is timed by the first bytes a player needs after it, not by a whole block.
SEEK_READ_BYTES = 64 * 1024


def check_block(block_bytes: int) -> None:
    """The sequential pattern's block size: 128 KiB to 1 MiB, the range a player's reads use."""
    if not MIN_BLOCK_BYTES <= block_bytes <= MAX_BLOCK_BYTES:
        raise SafetyError(
            f"sequential block must be between 128KiB and 1MiB, got {block_bytes} bytes"
        )


@dataclass
class SequentialResult:
    offset: int
    span: int
    block_bytes: int
    bytes_read: int = 0
    read_seconds: list[float] = field(default_factory=list)
    elapsed_s: float = 0.0
    seek_seconds: list[float] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "pattern": SEQUENTIAL_UNPACED,
            "offset": self.offset,
            "span_bytes": self.span,
            "block_bytes": self.block_bytes,
            "bytes_read": self.bytes_read,
            "reads": len(self.read_seconds),
            "elapsed_s": self.elapsed_s,
            "mb_per_s": throughput_mbps(self.bytes_read, self.elapsed_s),
            "read_s": latency_summary(self.read_seconds),
            "seeks": len(self.seek_seconds),
            "seek_ttfb_s": latency_summary(self.seek_seconds),
        }


def run_sequential(
    reader: Reader,
    *,
    offset: int,
    span: int,
    block_bytes: int,
    seeks: int = 0,
    seed: int = 0,
    clock: Callable[[], float] = time.perf_counter,
) -> SequentialResult:
    """Read [offset, offset + span) back to back in `block_bytes` reads, then time `seeks`
    random seeks (each reads SEEK_READ_BYTES at a seeded offset, timed to its first bytes).

    The span stops at the end of the file. A short read ends the pass early, as EOF does.
    The seek offsets are drawn from `seed`, so the same seed gives the same seeks.
    """
    check_block(block_bytes)
    if seeks < 0:
        raise ValueError("seeks must be zero or more")
    if span <= 0:
        raise ValueError("span must be positive")
    if not 0 <= offset < reader.size:
        raise ValueError(f"offset {offset} is outside the file ({reader.size} bytes)")
    end = min(reader.size, offset + span)
    result = SequentialResult(offset=offset, span=span, block_bytes=block_bytes)

    position = offset
    started = clock()
    while position < end:
        want = min(block_bytes, end - position)
        began = clock()
        data = reader.pread(position, want)
        result.read_seconds.append(clock() - began)
        if not data:
            break  # EOF before the span ends
        position += len(data)
    result.elapsed_s = clock() - started
    result.bytes_read = position - offset

    rng = random.Random(seed)
    seek_span = max(1, reader.size - SEEK_READ_BYTES)
    for _ in range(seeks):
        target = rng.randrange(0, seek_span)
        began = clock()
        reader.pread(target, min(SEEK_READ_BYTES, reader.size - target))
        result.seek_seconds.append(clock() - began)
    return result
