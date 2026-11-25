"""The cold-offset ledger (T10): avoids reserved ranges and the head and tail, falls over to the
next release, writes before reads, holds one run at a time, and a plan writes nothing."""

from __future__ import annotations

import itertools
import json
import random
from pathlib import Path

import pytest

from nzbvfs_bench.cli import build_parser, prepare
from nzbvfs_bench.discover import MIN_RELEASE_BYTES
from nzbvfs_bench.ledger import (
    Ledger,
    LedgerBusy,
    LedgerError,
    allowed_span,
    ledger_lock,
    window_bytes,
)

GIB = 1024**3
SIZE = 10 * GIB


def sparse(path: Path, size: int) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as handle:
        handle.truncate(size)
    return str(path)


def test_t10_reservations_avoid_each_other_and_the_head_and_tail(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "ledger.json")
    rng = random.Random(7)
    window = 500 * 1024 * 1024
    lo, hi = allowed_span(SIZE)
    reservations = []
    for _ in range(6):
        reservation = ledger.reserve("/mnt/nzbvfs/library/a.mkv", SIZE, window, rng, "r1")
        assert reservation is not None
        reservations.append(reservation)

    for reservation in reservations:
        assert lo <= reservation.start
        assert reservation.start + reservation.length <= hi
        assert reservation.length == window
    ordered = sorted(reservations, key=lambda r: r.start)
    for first, second in itertools.pairwise(ordered):
        assert first.start + first.length <= second.start  # no two windows overlap


def test_t10_a_later_run_avoids_the_ranges_an_earlier_run_saved(tmp_path: Path) -> None:
    path = tmp_path / "ledger.json"
    window = 800 * 1024 * 1024
    first = Ledger(path)
    earlier = first.reserve("a.mkv", SIZE, window, random.Random(1), "run-1")
    assert earlier is not None
    first.save()

    later = Ledger.load(path)
    again = later.reserve("a.mkv", SIZE, window, random.Random(1), "run-2")
    assert again is not None
    assert (
        again.start + again.length <= earlier.start or earlier.start + earlier.length <= again.start
    )
    saved = json.loads(path.read_text(encoding="utf-8"))
    run_ids = [s["run_id"] for s in saved["files"]["a.mkv"]["reserved"]]
    assert run_ids == ["run-1"]  # the second run is not saved yet: save is explicit


def test_t10_a_file_with_no_free_range_gives_none(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "ledger.json")
    rng = random.Random(0)
    full = ledger.reserve("a.mkv", SIZE, 10**15, rng, "r")  # longer than the span: cut to it
    assert full is not None
    assert ledger.room_bytes("a.mkv", SIZE) == 0
    assert ledger.reserve("a.mkv", SIZE, 1, rng, "r") is None


def test_t10_a_window_is_duration_times_bitrate_times_1_1_plus_64_mib() -> None:
    assert window_bytes(300, 2.5e6) == int(300 * 2.5e6 * 1.1) + 64 * 1024 * 1024


def test_t10_a_changed_file_size_invalidates_its_saved_ranges(tmp_path: Path) -> None:
    path = tmp_path / "ledger.json"
    ledger = Ledger(path)
    ledger.reserve("a.mkv", SIZE, 10**15, random.Random(0), "r")
    ledger.save()
    reloaded = Ledger.load(path)
    assert reloaded.room_bytes("a.mkv", SIZE) == 0
    assert reloaded.room_bytes("a.mkv", SIZE // 2) > 0


def test_t10_the_same_seed_and_ledger_give_the_same_offsets(tmp_path: Path) -> None:
    starts = []
    for name in ("one", "two"):
        ledger = Ledger(tmp_path / name / "ledger.json")
        reservation = ledger.reserve("a.mkv", SIZE, 10**8, random.Random(42), "r")
        assert reservation is not None
        starts.append(reservation.start)
    assert starts[0] == starts[1]


def test_t10_a_corrupt_ledger_is_a_ledger_error_not_a_silent_reset(tmp_path: Path) -> None:
    path = tmp_path / "ledger.json"
    path.write_text("{ broken", encoding="utf-8")
    with pytest.raises(LedgerError):
        Ledger.load(path)


def test_t10_the_lock_refuses_a_second_holder_and_releases_on_exit(tmp_path: Path) -> None:
    lock = tmp_path / "ledger.lock"
    with ledger_lock(lock), pytest.raises(LedgerBusy), ledger_lock(lock):
        pass
    with ledger_lock(lock):
        pass  # free again once the first holder has left


def test_t10_a_run_saves_its_ranges_before_any_read(tmp_path: Path) -> None:
    media = sparse(tmp_path / "films" / "Film.mkv", MIN_RELEASE_BYTES + 1)
    out = tmp_path / "out"
    args = build_parser().parse_args(
        [
            "run",
            "--files",
            media,
            "--bitrate-mbps",
            "20",
            "--duration",
            "300",
            "--bitrate-source",
            "flag",
            "--api",
            "",
            "--out",
            str(out),
            "--mount",
            str(tmp_path / "mnt"),
        ]
    )
    prepared = prepare(args, commit=True)
    try:
        # prepare() is the last step before the runner reads: the ranges must already be on disk.
        saved = json.loads((out / "ledger.json").read_text(encoding="utf-8"))
        (entry,) = saved["files"][media]["reserved"]
        assert entry["start"] == prepared.picks[0].start_offset
        assert entry["run_id"] == prepared.run_id
    finally:
        for reader in prepared.readers:
            reader.close()


def test_t10_a_plan_writes_nothing(tmp_path: Path) -> None:
    media = sparse(tmp_path / "films" / "Film.mkv", MIN_RELEASE_BYTES + 1)
    out = tmp_path / "out"
    args = build_parser().parse_args(
        [
            "plan",
            "--files",
            media,
            "--bitrate-source",
            "flag",
            "--out",
            str(out),
            "--mount",
            str(tmp_path / "mnt"),
        ]
    )
    prepared = prepare(args, commit=False)
    assert prepared.picks[0].start_offset >= 0
    assert not (out / "ledger.json").exists()
    assert not out.exists() or not any(out.iterdir())


def test_t10_a_release_with_no_room_falls_to_the_next_candidate(tmp_path: Path) -> None:
    mount = tmp_path / "mnt"
    full = sparse(mount / "library" / "Full.Release" / "Full.mkv", MIN_RELEASE_BYTES + 100)
    free = sparse(mount / "library" / "Free.Release" / "Free.mkv", MIN_RELEASE_BYTES + 200)
    out = tmp_path / "out"
    out.mkdir()
    # The full release has its whole allowed span already reserved by an earlier run.
    seeded = Ledger(out / "ledger.json")
    seeded.reserve(full, MIN_RELEASE_BYTES + 100, 10**15, random.Random(0), "earlier")
    seeded.save()

    args = build_parser().parse_args(
        [
            "plan",
            "--streams",
            "1",
            "--mount",
            str(mount),
            "--out",
            str(out),
            "--bitrate-source",
            "flag",
            "--api",
            "",
            "--seed",
            "0",
        ]
    )
    prepared = prepare(args, commit=False)
    (pick,) = prepared.picks
    assert pick.path == free
    assert prepared.discovery is not None and prepared.discovery["selected"] == 1


def test_t10_an_explicit_file_with_no_room_is_refused(tmp_path: Path) -> None:
    media = sparse(tmp_path / "films" / "Film.mkv", MIN_RELEASE_BYTES + 1)
    out = tmp_path / "out"
    out.mkdir()
    seeded = Ledger(out / "ledger.json")
    seeded.reserve(media, MIN_RELEASE_BYTES + 1, 10**15, random.Random(0), "earlier")
    seeded.save()
    args = build_parser().parse_args(
        [
            "plan",
            "--files",
            media,
            "--bitrate-source",
            "flag",
            "--out",
            str(out),
            "--mount",
            str(tmp_path / "mnt"),
        ]
    )
    with pytest.raises(ValueError, match="no cold range left"):
        prepare(args, commit=False)


def test_back_random_window_is_larger_by_the_lead() -> None:
    from nzbvfs_bench.player import PlayConfig

    cfg = PlayConfig(
        bitrate_bps=1000.0, duration_s=100.0, seek="back-random", back_min_s=10.0, back_max_s=40.0
    )
    assert cfg.lead_bytes_for(2000.0) == 80_000
    assert window_bytes(100.0, 2000.0) + cfg.lead_bytes_for(2000.0) > window_bytes(100.0, 2000.0)
