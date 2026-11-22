"""The sequential-unpaced pattern: back-to-back block reads, timed seeks, and the CLI path."""

from __future__ import annotations

import errno
import json
from pathlib import Path

import pytest
from tests.fakes import ScriptedReader

from nzbvfs_bench.cli import main
from nzbvfs_bench.player import VirtualClock
from nzbvfs_bench.safety import SafetyError
from nzbvfs_bench.sequential import (
    SEEK_READ_BYTES,
    SEQUENTIAL_UNPACED,
    check_block,
    run_sequential,
)

MIB = 1024 * 1024


def scripted(size: int, latency: float = 0.5, faults: dict[int, int] | None = None):
    clock = VirtualClock()
    return clock, ScriptedReader(clock, size, latency=latency, faults=faults)


def test_block_size_is_bounded_to_128kib_through_1mib() -> None:
    check_block(128 * 1024)
    check_block(MIB)
    with pytest.raises(SafetyError):
        check_block(127 * 1024)
    with pytest.raises(SafetyError):
        check_block(2 * MIB)


def test_reads_go_back_to_back_in_block_sized_reads() -> None:
    clock, reader = scripted(size=10 * MIB, latency=0.5)
    result = run_sequential(
        reader, offset=0, span=4 * MIB, block_bytes=MIB, seeks=0, clock=clock.now
    )
    assert [(offset, size) for _, offset, size in reader.log] == [
        (0, MIB),
        (MIB, MIB),
        (2 * MIB, MIB),
        (3 * MIB, MIB),
    ]
    # no gap between reads: each starts the instant the previous one returned
    assert [start for start, _, _ in reader.log] == [0.0, 0.5, 1.0, 1.5]
    assert result.bytes_read == 4 * MIB
    assert result.elapsed_s == pytest.approx(2.0)
    summary = result.as_dict()
    assert summary["mb_per_s"] == pytest.approx(4 * MIB / 2.0 / 1_000_000)
    assert summary["read_s"]["p50"] == pytest.approx(0.5)
    assert summary["read_s"]["p95"] == pytest.approx(0.5)
    assert summary["reads"] == 4


def test_span_stops_at_end_of_file_with_a_short_last_block() -> None:
    clock, reader = scripted(size=int(2.5 * MIB), latency=0.1)
    result = run_sequential(
        reader, offset=0, span=8 * MIB, block_bytes=MIB, seeks=0, clock=clock.now
    )
    assert [size for _, _, size in reader.log] == [MIB, MIB, MIB // 2]
    assert result.bytes_read == int(2.5 * MIB)


def test_an_empty_read_ends_the_pass_early() -> None:
    class ShortReader(ScriptedReader):
        def pread(self, offset: int, size: int) -> bytes:
            super().pread(offset, size)
            return b""  # EOF on the first read

    clock = VirtualClock()
    reader = ShortReader(clock, 4 * MIB, latency=0.1)
    result = run_sequential(reader, offset=0, span=4 * MIB, block_bytes=MIB, clock=clock.now)
    assert result.bytes_read == 0
    assert result.as_dict()["mb_per_s"] == 0.0


def test_seeks_are_timed_to_their_first_bytes_and_repeat_for_one_seed() -> None:
    def run_once() -> tuple[list[int], dict]:
        clock, reader = scripted(size=8 * MIB, latency=0.2)
        result = run_sequential(
            reader, offset=0, span=MIB, block_bytes=MIB, seeks=5, seed=7, clock=clock.now
        )
        seeks = reader.log[1:]  # the pass is one 1 MiB read; the seeks follow it
        assert len(seeks) == 5
        assert all(size == SEEK_READ_BYTES for _, _, size in seeks)
        return [offset for _, offset, _ in seeks], result.as_dict()

    offsets, summary = run_once()
    again, _ = run_once()
    assert offsets == again  # the same seed draws the same seek targets
    assert len(set(offsets)) > 1
    assert summary["seeks"] == 5
    assert summary["seek_ttfb_s"]["p95"] == pytest.approx(0.2)


def test_a_read_error_is_raised_not_hidden() -> None:
    clock, reader = scripted(size=4 * MIB, latency=0.1, faults={1: errno.EIO})
    with pytest.raises(OSError):
        run_sequential(reader, offset=0, span=4 * MIB, block_bytes=MIB, clock=clock.now)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"offset": 4 * MIB, "span": MIB, "block_bytes": MIB},  # offset at the end of the file
        {"offset": 0, "span": 0, "block_bytes": MIB},
        {"offset": 0, "span": MIB, "block_bytes": 2 * MIB},
        {"offset": 0, "span": MIB, "block_bytes": MIB, "seeks": -1},
    ],
)
def test_bad_arguments_are_refused(kwargs: dict) -> None:
    clock, reader = scripted(size=4 * MIB)
    with pytest.raises(ValueError):
        run_sequential(reader, clock=clock.now, **kwargs)


def make_media(path: Path, size: int) -> Path:
    with path.open("wb") as handle:
        handle.truncate(size)
    return path


def test_cli_writes_a_report_and_prints_the_summary(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    media = make_media(tmp_path / "a.mkv", 4 * MIB)
    out = tmp_path / "out"
    code = main(
        [
            "run",
            "--pattern",
            SEQUENTIAL_UNPACED,
            "--files",
            str(media),
            "--chunk",
            "256KiB",
            "--span",
            "2MiB",
            "--offset",
            "0",
            "--seeks",
            "4",
            "--out",
            str(out),
        ]
    )
    assert code == 0
    printed = capsys.readouterr().out
    assert "sequential-unpaced:" in printed
    assert "seek ttfb" in printed
    [report_path] = sorted(out.glob("sequential-*.json"))
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["pattern"] == SEQUENTIAL_UNPACED
    assert report["bytes_read"] == 2 * MIB
    assert report["block_bytes"] == 256 * 1024
    assert report["reads"] == 8
    assert report["seeks"] == 4
    assert report["file_bytes"] == 4 * MIB
    assert report["mb_per_s"] is not None


@pytest.mark.parametrize(
    "extra",
    [
        ["--chunk", "2MiB"],  # block above 1 MiB
        ["--chunk", "64KiB"],  # block below 128 KiB
        ["--seeks", "-1"],
    ],
)
def test_cli_refuses_bad_sequential_settings(tmp_path: Path, extra: list[str]) -> None:
    media = make_media(tmp_path / "a.mkv", 4 * MIB)
    code = main(
        [
            "run",
            "--pattern",
            SEQUENTIAL_UNPACED,
            "--files",
            str(media),
            "--out",
            str(tmp_path / "out"),
            *extra,
        ]
    )
    assert code == 2


def test_cli_sequential_needs_exactly_one_file(tmp_path: Path) -> None:
    first = make_media(tmp_path / "a.mkv", 4 * MIB)
    second = make_media(tmp_path / "b.mkv", 4 * MIB)
    code = main(
        [
            "run",
            "--pattern",
            SEQUENTIAL_UNPACED,
            "--files",
            str(first),
            str(second),
            "--out",
            str(tmp_path / "out"),
        ]
    )
    assert code == 2
    assert main(["run", "--pattern", SEQUENTIAL_UNPACED, "--out", str(tmp_path / "out")]) == 2
