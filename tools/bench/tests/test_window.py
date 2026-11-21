"""Reads stay in the ledger reservation (T10, design section 3.4).

A stream confined to its window never reads or seeks outside it: a scrub seek lands inside,
the window-end wrap goes back to the window start, and the byte ranges a run reads are merged,
recorded in the ledger, and never reserved by a later run. Every assertion is about outcomes.
None of them depends on how long the test took in real time.
"""

from __future__ import annotations

import itertools
import json
import random
from pathlib import Path

from nzbvfs_bench.ledger import Ledger, allowed_span, window_bytes
from nzbvfs_bench.player import PlayConfig, StreamPlayer, VirtualClock
from nzbvfs_bench.runner import Runner, RunSpec

MIB = 1024**2
GIB = 1024**3
SIZE = 10 * GIB  # a number only: nothing is allocated, and no read returns more than 4 KiB
BITRATE = 300_000.0


class SmallReader:
    """A file of `size` bytes that returns a small fixed object per read, and logs every
    requested (offset, size). The file's content is never held in memory."""

    def __init__(self, size: int, returned: int = 4096) -> None:
        self.size = size
        self._returned = returned
        self.log: list[tuple[int, int]] = []

    def pread(self, offset: int, size: int) -> bytes:
        self.log.append((offset, size))
        return bytes(max(0, min(size, self._returned, self.size - offset)))

    def close(self) -> None:
        pass


def inside(requests: list[tuple[int, int]], window: tuple[int, int]) -> bool:
    return all(window[0] <= offset and offset + size <= window[1] for offset, size in requests)


def play(reader: SmallReader, window: tuple[int, int], config: PlayConfig, **kwargs: bool):
    return StreamPlayer(
        reader, "film.mkv", config, clock=VirtualClock(), window=window, **kwargs
    ).run()


def window_at(lo: int, offset: int, length: int) -> tuple[int, int]:
    return (lo + offset, lo + offset + length)


def test_t10_a_scrub_seek_never_reads_outside_the_window() -> None:
    lo, _ = allowed_span(SIZE)
    window = window_at(lo, 10 * MIB, 3 * MIB)
    reader = SmallReader(SIZE)
    config = PlayConfig(bitrate_bps=BITRATE, duration_s=60.0, chunk_bytes=MIB, seek="scrub", seed=3)

    result = play(reader, window, config)

    assert result.seeks, "the scrub plan must have produced seeks for this test to mean anything"
    assert reader.log
    assert inside(reader.log, window)
    assert result.window == window


def test_t10_a_window_wrap_goes_back_to_the_window_start() -> None:
    lo, _ = allowed_span(SIZE)
    window = window_at(lo, 5 * MIB, 3 * MIB // 2)
    reader = SmallReader(SIZE)
    config = PlayConfig(bitrate_bps=BITRATE, duration_s=30.0, chunk_bytes=MIB, seek="none", seed=1)

    play(reader, window, config)

    assert inside(reader.log, window)
    # The stream reached the window end more than once, so it wrapped: reads came back to
    # the window start, not to a fresh offset outside the reservation.
    assert sum(1 for offset, _ in reader.log if offset == window[0]) >= 2


def test_t10_recorded_read_ranges_are_inside_the_reservation_and_merged(tmp_path: Path) -> None:
    ledger = Ledger(tmp_path / "ledger.json")
    reservation = ledger.reserve("film.mkv", SIZE, 3 * MIB, random.Random(5), "run-a")
    assert reservation is not None
    window = (reservation.start, reservation.start + reservation.length)
    config = PlayConfig(bitrate_bps=BITRATE, duration_s=20.0, chunk_bytes=MIB, seek="scrub", seed=3)

    result = play(SmallReader(SIZE), window, config, window_cut=reservation.cut)

    ranges = result.read_ranges
    assert ranges
    assert all(window[0] <= start < end <= window[1] for start, end in ranges)
    # Merged: sorted, and no two entries touch or overlap, so one entry per range, not per chunk.
    assert all(
        prev_end < next_start for (_, prev_end), (next_start, _) in itertools.pairwise(ranges)
    )
    assert len(ranges) < result.reads

    ledger.record_reads("film.mkv", SIZE, ranges, "run-a")
    ledger.save()
    later = Ledger.load(tmp_path / "ledger.json")
    rng = random.Random(9)
    for _ in range(20):
        fresh = later.reserve("film.mkv", SIZE, 64 * MIB, rng, "run-b")
        assert fresh is not None
        for start, end in ranges:
            assert fresh.start + fresh.length <= start or end <= fresh.start


def test_t10_a_later_run_never_reserves_bytes_a_run_read(tmp_path: Path) -> None:
    # Reads recorded without a reservation (a run that read outside its window, or an older
    # run) must still be kept out of every later reservation.
    ledger = Ledger(tmp_path / "ledger.json")
    lo, _ = allowed_span(SIZE)
    read = [(lo + 1 * GIB, lo + 1 * GIB + 512 * MIB), (lo + 2 * GIB, lo + 2 * GIB + 64 * MIB)]
    ledger.record_reads("film.mkv", SIZE, read, "run-a")
    rng = random.Random(4)
    for _ in range(30):
        reservation = ledger.reserve("film.mkv", SIZE, 128 * MIB, rng, "run-b")
        assert reservation is not None
        for start, end in read:
            assert reservation.start + reservation.length <= start or end <= reservation.start


def test_t10_a_run_saves_its_read_ranges_and_reports_the_window(tmp_path: Path) -> None:
    # A small file: the window is longer than its 2-98 % span, so it is cut and flagged.
    size = 8 * MIB
    path = str(tmp_path / "small.mkv")
    out = tmp_path / "out"
    out.mkdir()
    ledger = Ledger(out / "ledger.json")
    run_id = "run-c"
    reservation = ledger.reserve(path, size, window_bytes(1.0, BITRATE), random.Random(1), run_id)
    assert reservation is not None and reservation.cut
    ledger.save()  # prepare saves before any read; mirrored here
    window = (reservation.start, reservation.start + reservation.length)
    reader = SmallReader(size)
    spec = RunSpec(
        readers=[reader],
        paths=[path],
        play=PlayConfig(bitrate_bps=BITRATE, duration_s=1.0, chunk_bytes=MIB, seek="scrub", seed=2),
        out_dir=out,
        budget_s=30.0,
        run_id=run_id,
        windows=[window],
        window_cuts=[reservation.cut],
        ledger=ledger,
    )

    outcome = Runner(spec).run()

    (stream,) = outcome.report["streams"]
    assert stream["window"] == list(window)
    assert stream["window_cut"] is True
    assert inside(reader.log, window)
    saved = json.loads((out / "ledger.json").read_text(encoding="utf-8"))
    recorded = [(item["start"], item["end"]) for item in saved["files"][path]["read"]]
    assert recorded == [tuple(span) for span in stream["read_ranges"]]
    assert all(window[0] <= start < end <= window[1] for start, end in recorded)
