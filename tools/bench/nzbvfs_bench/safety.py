"""Safety guards for the harness (design section 3.8).

The harness only ever reads: files are opened O_RDONLY, the output directory may not sit
under the mount under test, and every run has a wall-clock deadline.
"""

from __future__ import annotations

import os
from pathlib import Path

HARNESS_DEADLINE_MARGIN_S = 120.0
MAX_CHUNK_BYTES = 16 * 1024 * 1024


class SafetyError(ValueError):
    """A configuration that a safety guard refuses (exit code 2)."""


def harness_deadline_s(duration_s: float) -> float:
    """Wall-clock budget for one run: the stream duration plus a fixed margin."""
    return duration_s + HARNESS_DEADLINE_MARGIN_S


def check_chunk(chunk_bytes: int) -> None:
    """A FUSE request over 16 MiB is refused by nzbvfs (EINVAL), so the chunk is capped."""
    if not 0 < chunk_bytes <= MAX_CHUNK_BYTES:
        raise SafetyError(f"chunk must be between 1 byte and 16 MiB, got {chunk_bytes}")


def assert_read_only(flags: int) -> None:
    """Only O_RDONLY may open a file under test."""
    if flags != os.O_RDONLY:
        raise SafetyError(f"refusing to open with flags {flags:#x}; only O_RDONLY is allowed")


def check_out_dir(out: Path, mount: Path) -> None:
    """Refuse an output directory equal to, or inside, the mount under test."""
    out_resolved = out.resolve()
    mount_resolved = mount.resolve()
    if out_resolved == mount_resolved or mount_resolved in out_resolved.parents:
        raise SafetyError(
            f"--out {out_resolved} is under the mount {mount_resolved}; choose another directory"
        )
