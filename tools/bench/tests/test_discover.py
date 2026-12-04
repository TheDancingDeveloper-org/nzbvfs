"""Discovery rules and seed stability (T8), and the bitrate seam: ffprobe, fallback and scale (T9).

No mount is needed: the release files are sparse, and ffprobe is a fake behind the seam.
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import pytest

from nzbvfs_bench.cli import build_parser, prepare
from nzbvfs_bench.discover import (
    MIN_RELEASE_BYTES,
    PROBE_TIMEOUT_S,
    Candidate,
    DiscoveryError,
    load_catalogue,
    parse_ffprobe_bitrate,
    parse_roots,
    probe_ffprobe,
    resolve_bitrate,
    scan,
    seeded_order,
)

BIG = MIN_RELEASE_BYTES


def sparse(path: Path, size: int) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as handle:
        handle.truncate(size)
    return str(path)


def build_mount(root: Path) -> Path:
    mount = root / "mnt"
    sparse(mount / "library" / "Show.S01E01" / "Show.S01E01.mkv", BIG + 1)
    sparse(mount / "library" / "Show.S01E02" / "Show.S01E02.mkv", BIG + 2)
    # Skipped: a sample inside a release, a sample directory, a small file, a non-video file,
    # a file outside library/ and complete/.
    sparse(mount / "library" / "Show.S01E01" / "Show.S01E01-sample.mkv", BIG * 3)
    sparse(mount / "library" / "Show.S01E02" / "Sample" / "clip.mkv", BIG * 3)
    sparse(mount / "library" / "Show.S01E02" / "tiny.mkv", 10_000_000)
    sparse(mount / "library" / "Show.S01E02" / "Show.nfo", BIG * 3)
    sparse(mount / "stray.mkv", BIG * 3)
    # complete/<category>/<release>/ keeps only its largest file.
    sparse(mount / "complete" / "tv" / "Release.B" / "part-a.mp4", BIG + 5)
    sparse(mount / "complete" / "tv" / "Release.B" / "part-b.mkv", BIG + 9)
    return mount


def test_t8_scan_keeps_the_largest_file_per_release_and_skips_the_rest(tmp_path: Path) -> None:
    mount = build_mount(tmp_path)
    found = {(c.release, Path(c.path).name, c.size) for c in scan(mount)}
    assert found == {
        ("Show.S01E01", "Show.S01E01.mkv", BIG + 1),
        ("Show.S01E02", "Show.S01E02.mkv", BIG + 2),
        ("Release.B", "part-b.mkv", BIG + 9),
    }


def test_wi4446_every_episode_in_a_season_folder_is_its_own_release(tmp_path: Path) -> None:
    mount = tmp_path / "mnt"
    season = mount / "library" / "Show" / "Season 01"
    episodes = [sparse(season / f"Show.S01E{n:02d}.mkv", BIG + n) for n in range(1, 16)]
    # Each episode is its own release: all 15 are candidates, not the largest one.
    found = scan(mount)
    assert sorted(c.path for c in found) == sorted(episodes)
    assert len(found) == 15
    assert {c.release for c in found} == {f"Show.S01E{n:02d}" for n in range(1, 16)}


def test_wi4446_complete_still_keeps_only_the_largest_file_per_directory(tmp_path: Path) -> None:
    mount = tmp_path / "mnt"
    release = mount / "complete" / "tv" / "Season.Pack"
    sparse(release / "ep1.mkv", BIG + 1)
    sparse(release / "ep2.mkv", BIG + 2)
    sparse(mount / "complete" / "tv" / "Other" / "only.mkv", BIG + 3)
    found = {(c.release, Path(c.path).name) for c in scan(mount)}
    assert found == {("Season.Pack", "ep2.mkv"), ("Other", "only.mkv")}


def test_t8_a_missing_mount_is_a_discovery_error(tmp_path: Path) -> None:
    with pytest.raises(DiscoveryError):
        scan(tmp_path / "nowhere")


def _candidates(count: int) -> list[Candidate]:
    return [
        Candidate(
            path=f"/mnt/nzbvfs/library/r{index:02d}/r{index:02d}.mkv",
            size=BIG,
            release=f"r{index:02d}",
        )
        for index in range(count)
    ]


def test_t8_the_seeded_order_is_stable_for_a_seed_and_differs_between_seeds() -> None:
    pool = _candidates(12)
    first = [c.path for c in seeded_order(pool, 0)]
    again = [c.path for c in seeded_order(list(reversed(pool)), 0)]
    other = [c.path for c in seeded_order(pool, 1)]
    assert first == again  # independent of the input order
    assert first != other
    assert sorted(first) == sorted(c.path for c in pool)


def test_t8_the_catalogue_is_cached_until_refresh(tmp_path: Path) -> None:
    mount = build_mount(tmp_path)
    cache = tmp_path / "out" / "catalogue.json"

    first = load_catalogue(cache, mount)
    assert first.status == "miss"
    assert len(first.candidates) == 3
    assert cache.exists()

    sparse(mount / "library" / "Show.S02E01" / "Show.S02E01.mkv", BIG + 3)
    cached = load_catalogue(cache, mount)
    assert cached.status == "hit"
    assert len(cached.candidates) == 3  # the cache is trusted until --refresh

    refreshed = load_catalogue(cache, mount, refresh=True)
    assert refreshed.status == "refreshed"
    assert len(refreshed.candidates) == 4


def test_t8_a_cache_for_another_mount_or_a_corrupt_cache_is_rebuilt(tmp_path: Path) -> None:
    mount = build_mount(tmp_path)
    cache = tmp_path / "out" / "catalogue.json"
    cache.parent.mkdir(parents=True)
    cache.write_text(
        json.dumps({"schema": "nzbvfs-bench/catalogue", "mount": "/elsewhere", "candidates": []}),
        encoding="utf-8",
    )
    assert load_catalogue(cache, mount).status == "miss"
    cache.write_text("{ not json", encoding="utf-8")
    assert load_catalogue(cache, mount).status == "miss"


def test_t8_an_empty_walk_is_not_cached(tmp_path: Path) -> None:
    mount = tmp_path / "mnt"
    (mount / "library").mkdir(parents=True)
    cache = tmp_path / "out" / "catalogue.json"
    catalogue = load_catalogue(cache, mount)
    assert catalogue.candidates == []
    assert not cache.exists()


def test_t8_too_few_releases_exits_two(tmp_path: Path) -> None:
    from nzbvfs_bench.cli import main

    mount = tmp_path / "mnt"
    sparse(mount / "library" / "Only.One" / "Only.One.mkv", BIG + 1)
    code = main(
        [
            "run",
            "--streams",
            "2",
            "--mount",
            str(mount),
            "--out",
            str(tmp_path / "out"),
            "--api",
            "",
            "--bitrate-source",
            "flag",
        ]
    )
    assert code == 2


# ----- T9: the bitrate seam -----------------------------------------------------------


class _Completed:
    def __init__(self, returncode: int, stdout: str) -> None:
        self.returncode = returncode
        self.stdout = stdout


def test_t9_ffprobe_bit_rate_is_read_and_converted_to_bytes_per_second() -> None:
    body = json.dumps({"format": {"duration": "600.0", "bit_rate": "8000000"}})
    assert parse_ffprobe_bitrate(body) == 1_000_000.0


def test_t9_the_ffprobe_call_has_a_sixty_second_timeout_and_is_read_only() -> None:
    seen: dict[str, Any] = {}

    def fake(command: list[str], **kwargs: Any) -> _Completed:
        seen.update(kwargs)
        seen["command"] = command
        return _Completed(0, json.dumps({"format": {"bit_rate": "16000000"}}))

    assert probe_ffprobe("/mnt/x.mkv", run=fake) == 2_000_000.0
    assert PROBE_TIMEOUT_S == 60.0
    assert seen["timeout"] == 60.0
    assert seen["command"][0] == "ffprobe" and seen["command"][-1] == "/mnt/x.mkv"


@pytest.mark.parametrize(
    "outcome",
    [
        "timeout",
        "missing",
        "failed",
        "garbage",
    ],
)
def test_t9_any_ffprobe_failure_falls_back_to_none(outcome: str) -> None:
    def fake(command: list[str], **kwargs: Any) -> _Completed:
        if outcome == "timeout":
            raise subprocess.TimeoutExpired(command, kwargs["timeout"])
        if outcome == "missing":
            raise FileNotFoundError("ffprobe")
        if outcome == "failed":
            return _Completed(1, "")
        return _Completed(0, "not json")

    assert probe_ffprobe("/mnt/x.mkv", run=fake) is None


def test_t9_auto_uses_ffprobe_when_it_answers_and_the_flag_otherwise() -> None:
    assert resolve_bitrate("a", flag_bps=2.5e6, mode="auto", probe=lambda _p: 5e5) == (
        5e5,
        "ffprobe",
    )
    assert resolve_bitrate("a", flag_bps=2.5e6, mode="auto", probe=lambda _p: None) == (
        2.5e6,
        "flag",
    )


def test_t9_flag_mode_never_probes() -> None:
    calls: list[str] = []

    def probe(path: str) -> float:
        calls.append(path)
        return 5e5

    assert resolve_bitrate("a", flag_bps=2.5e6, mode="flag", probe=probe) == (2.5e6, "flag")
    assert calls == []


def test_t9_scale_and_source_reach_the_plan(tmp_path: Path) -> None:
    media = sparse(tmp_path / "films" / "Film.mkv", BIG + 1)
    args = build_parser().parse_args(
        [
            "plan",
            "--files",
            media,
            "--bitrate-mbps",
            "20",
            "--bitrate-scale",
            "2",
            "--out",
            str(tmp_path / "out"),
            "--mount",
            str(tmp_path / "mnt"),
        ]
    )
    prepared = prepare(args, commit=False, probe=lambda _p: 4e6)
    (pick,) = prepared.picks
    assert pick.bitrate_source == "ffprobe"
    assert pick.bitrate_bps == 8e6  # the measured rate times the scale
    assert prepared.config["bitrate_mode"] == "auto"
    assert prepared.config["bitrate_source"] == "ffprobe"


# ----- WI-5164: Movies/ + TV/ fallback and --roots -------------------------------


def build_rclone_mount(root: Path) -> Path:
    mount = root / "ether"
    sparse(mount / "Movies" / "Film (2020)" / "Film.2020.mkv", BIG + 1)
    sparse(mount / "Movies" / "Film (2020)" / "Film.2020.mp4", BIG + 2)
    sparse(mount / "TV" / "Show" / "Season 01" / "Show.S01E01.mkv", BIG + 3)
    sparse(mount / "TV" / "Show" / "Season 01" / "Show.S01E02.avi", BIG + 4)
    sparse(mount / "TV" / "Show" / "Season 01" / "tiny.mkv", 1_000)
    sparse(mount / "Other" / "Extra.m4v", BIG + 5)
    return mount


def test_wi5164_movies_and_tv_are_auto_detected_without_library_or_complete(
    tmp_path: Path,
) -> None:
    mount = build_rclone_mount(tmp_path)
    found = {(c.release, c.size) for c in scan(mount)}
    # Every qualifying file is its own release, as under library/; Other/ is not walked.
    assert found == {
        ("Film.2020", BIG + 1),
        ("Film.2020", BIG + 2),
        ("Show.S01E01", BIG + 3),
        ("Show.S01E02", BIG + 4),
    }


def test_wi5164_only_tv_present_is_still_detected(tmp_path: Path) -> None:
    mount = tmp_path / "m"
    sparse(mount / "TV" / "S" / "S.S01E01.mkv", BIG)
    assert [c.release for c in scan(mount)] == ["S.S01E01"]


def test_wi5164_library_present_ignores_movies_and_tv(tmp_path: Path) -> None:
    mount = build_mount(tmp_path)
    sparse(mount / "Movies" / "Film.mkv", BIG * 2)
    names = {Path(c.path).name for c in scan(mount)}
    assert names == {"Show.S01E01.mkv", "Show.S01E02.mkv", "part-b.mkv"}


def test_wi5164_explicit_roots_are_walked_per_file(tmp_path: Path) -> None:
    mount = build_rclone_mount(tmp_path)
    found = {c.release for c in scan(mount, ("Other", "TV/Show"))}
    assert found == {"Extra", "Show.S01E01", "Show.S01E02"}


def test_wi5164_parse_roots() -> None:
    assert parse_roots("") is None
    assert parse_roots(None) is None
    assert parse_roots(" Movies , TV/ ,") == ("Movies", "TV")
    with pytest.raises(DiscoveryError):
        parse_roots("../etc")


def test_wi5164_the_catalogue_cache_is_keyed_on_roots(tmp_path: Path) -> None:
    mount = build_rclone_mount(tmp_path)
    cache = tmp_path / "out" / "catalogue.json"
    first = load_catalogue(cache, mount, roots=("Other",))
    assert [c.release for c in first.candidates] == ["Extra"]
    assert load_catalogue(cache, mount, roots=("Other",)).status == "hit"
    other = load_catalogue(cache, mount)
    assert other.status == "miss"
    assert len(other.candidates) == 4


def test_wi5164_cli_roots_flag_and_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    mount = build_rclone_mount(tmp_path)
    out = tmp_path / "out"
    args = build_parser().parse_args(
        ["list", "--mount", str(mount), "--out", str(out), "--roots", "Other"]
    )
    assert args.roots == "Other"
    monkeypatch.setenv("NZBVFS_BENCH_ROOTS", "Movies,TV")
    args = build_parser().parse_args(["plan", "--mount", str(mount), "--out", str(out)])
    assert args.roots == "Movies,TV"
