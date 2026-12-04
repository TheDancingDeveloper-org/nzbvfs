"""Release discovery, the catalogue cache and the bitrate probe (design section 3.3).

Discovery walks ``library/`` and ``complete/`` (else ``Movies/`` and ``TV/``, or the
``--roots`` given) under the mount for video files of at least
200 MB, skipping anything named like a sample. Under ``library/`` each episode file is its
own release; under ``complete/`` each release directory keeps only its largest file. The
walk is cached in ``catalogue.json`` under the output directory, so a run does not walk a
large tree again; ``--refresh`` walks it again.

The bitrate comes from ffprobe (``format=bit_rate``, 60 s timeout) when ``auto`` is set and
ffprobe answers, else from the fixed flag. The source is reported per stream.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import subprocess
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

MIN_RELEASE_BYTES = 200 * 10**6
VIDEO_SUFFIXES = frozenset({".mkv", ".mp4", ".m4v", ".avi"})
ROOTS = ("library", "complete")
FALLBACK_ROOTS = ("Movies", "TV")
LIBRARY_ROOT = "library"
PER_DIRECTORY_ROOTS = frozenset({"complete"})
CATALOGUE_SCHEMA = "nzbvfs-bench/catalogue"
CATALOGUE_SCHEMA_VERSION = 1
PROBE_TIMEOUT_S = 60.0
BITRATE_AUTO = "auto"
BITRATE_FLAG = "flag"
BITRATE_MODES = (BITRATE_AUTO, BITRATE_FLAG)


class DiscoveryError(ValueError):
    """Too few releases to play, or no mount to walk (exit code 2)."""


@dataclass(frozen=True)
class Candidate:
    path: str
    size: int
    release: str


@dataclass(frozen=True)
class Catalogue:
    candidates: list[Candidate]
    status: str  # "hit", "miss" or "refreshed"
    cache_path: Path
    scanned_at: str


def is_sample(name: str) -> bool:
    return "sample" in name.lower()


def is_video(name: str) -> bool:
    return os.path.splitext(name)[1].lower() in VIDEO_SUFFIXES and not is_sample(name)


def parse_roots(text: str | None) -> tuple[str, ...] | None:
    """Comma-separated relative directories under the mount; None or empty means the default."""
    if not text:
        return None
    roots = tuple(part.strip().strip("/") for part in text.split(",") if part.strip().strip("/"))
    for root in roots:
        if ".." in Path(root).parts:
            raise DiscoveryError(f"--roots entry {root!r} must be a directory under --mount")
    return roots or None


def resolve_roots(mount: Path, roots: Sequence[str] | None = None) -> tuple[str, ...]:
    """The roots to walk: explicit ones, else library/ + complete/, else Movies/ + TV/.

    The Movies/ + TV/ fallback serves non-nzbvfs mounts such as an rclone WebDAV mount
    (WI-5164); it applies only when neither library/ nor complete/ exists.
    """
    if roots:
        return tuple(roots)
    if any((mount / name).is_dir() for name in ROOTS):
        return ROOTS
    return tuple(name for name in FALLBACK_ROOTS if (mount / name).is_dir())


def scan(mount: Path, roots: Sequence[str] | None = None) -> list[Candidate]:
    """Walk the mount and collect the eligible video files.

    Under ``library/`` every episode file is its own release, so a season folder holding
    many episodes gives many candidates (WI-4446). Under ``complete/`` a release directory
    keeps only its largest file. The label is the file stem under ``library/`` and the
    directory name under ``complete/``. Any other root (explicit ``--roots``, or the
    ``Movies/`` + ``TV/`` fallback) is treated like ``library/``.
    """
    if not mount.is_dir():
        raise DiscoveryError(f"mount {mount} is not a directory")
    found: list[Candidate] = []
    best: dict[str, Candidate] = {}
    for root_name in resolve_roots(mount, roots):
        root = mount / root_name
        if not root.is_dir():
            continue
        per_directory = root_name in PER_DIRECTORY_ROOTS
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames[:] = [name for name in dirnames if not is_sample(name)]
            for name in filenames:
                if not is_video(name):
                    continue
                full = os.path.join(dirpath, name)
                try:
                    size = os.stat(full).st_size
                except OSError:
                    continue
                if size < MIN_RELEASE_BYTES:
                    continue
                if not per_directory:
                    stem = os.path.splitext(name)[0]
                    found.append(Candidate(path=full, size=size, release=stem))
                    continue
                candidate = Candidate(path=full, size=size, release=os.path.basename(dirpath))
                current = best.get(dirpath)
                if current is None or (size, full) > (current.size, current.path):
                    best[dirpath] = candidate
    found.extend(best.values())
    return sorted(found, key=lambda candidate: candidate.path)


def load_catalogue(
    cache: Path, mount: Path, *, refresh: bool = False, roots: Sequence[str] | None = None
) -> Catalogue:
    """The cached walk when it matches this mount and roots, else a fresh walk that is cached."""
    key = list(roots) if roots else None
    if not refresh:
        cached = _read_cache(cache, mount, key)
        if cached is not None:
            candidates, scanned_at = cached
            return Catalogue(candidates, "hit", cache, scanned_at)
    candidates = scan(mount, roots)
    scanned_at = datetime.now(UTC).isoformat()
    if candidates:  # an empty walk is not cached, so a release added later is found
        _write_cache(cache, mount, candidates, scanned_at, key)
    return Catalogue(candidates, "refreshed" if refresh else "miss", cache, scanned_at)


def seeded_order(candidates: Sequence[Candidate], seed: int) -> list[Candidate]:
    """A stable pseudo-random order: the same seed and paths always give the same order."""

    def key(candidate: Candidate) -> str:
        return hashlib.sha256(f"{seed}\0{candidate.path}".encode()).hexdigest()

    return sorted(candidates, key=key)


def _read_cache(
    cache: Path, mount: Path, roots: list[str] | None = None
) -> tuple[list[Candidate], str] | None:
    try:
        data: Any = json.loads(cache.read_text(encoding="utf-8"))
        if data.get("schema") != CATALOGUE_SCHEMA or data.get("mount") != str(mount):
            return None
        if data.get("roots") != roots:
            return None
        candidates = [
            Candidate(path=str(item["path"]), size=int(item["size"]), release=str(item["release"]))
            for item in data["candidates"]
        ]
        return candidates, str(data.get("scanned_at", ""))
    except (OSError, ValueError, KeyError, TypeError):
        return None


def _write_cache(
    cache: Path,
    mount: Path,
    candidates: list[Candidate],
    scanned_at: str,
    roots: list[str] | None = None,
) -> None:
    body = {
        "schema": CATALOGUE_SCHEMA,
        "schema_version": CATALOGUE_SCHEMA_VERSION,
        "mount": str(mount),
        "roots": roots,
        "scanned_at": scanned_at,
        "candidates": [{"path": c.path, "size": c.size, "release": c.release} for c in candidates],
    }
    cache.parent.mkdir(parents=True, exist_ok=True)
    temporary = cache.with_name(cache.name + ".tmp")
    temporary.write_text(json.dumps(body, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(temporary, cache)


# ----- bitrate ------------------------------------------------------------------

Probe = Callable[[str], float | None]


def probe_ffprobe(path: str, run: Callable[..., Any] = subprocess.run) -> float | None:
    """The container bitrate in bytes per second from ffprobe, or None when it cannot say."""
    command = [
        "ffprobe",
        "-v",
        "error",
        "-show_entries",
        "format=duration,bit_rate",
        "-of",
        "json",
        path,
    ]
    try:
        completed = run(
            command, capture_output=True, text=True, timeout=PROBE_TIMEOUT_S, check=False
        )
    except (OSError, subprocess.SubprocessError):
        return None
    if completed.returncode != 0:
        return None
    return parse_ffprobe_bitrate(completed.stdout)


def parse_ffprobe_bitrate(text: str) -> float | None:
    """ffprobe prints bits per second; the player works in bytes per second."""
    try:
        value = float(json.loads(text)["format"]["bit_rate"])
    except (ValueError, KeyError, TypeError):
        return None
    return value / 8 if math.isfinite(value) and value > 0 else None


def resolve_bitrate(
    path: str, *, flag_bps: float, mode: str, probe: Probe = probe_ffprobe
) -> tuple[float, str]:
    """(bit/s, source): ffprobe in auto mode when it answers, else the fixed flag."""
    if mode == BITRATE_AUTO:
        measured = probe(path)
        if measured is not None:
            return measured, "ffprobe"
    return flag_bps, BITRATE_FLAG
