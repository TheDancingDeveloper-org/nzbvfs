"""Command line: unit parsing, configuration refusals (exit 2) and one end-to-end pass."""

from __future__ import annotations

from pathlib import Path

import pytest

from nzbvfs_bench.cli import ConfigError, main, parse_seconds, parse_size


def make_media(root: Path, size: int = 2 * 1024 * 1024) -> Path:
    media = root / "a.mkv"
    with media.open("wb") as handle:
        handle.truncate(size)
    return media


def test_size_and_duration_units() -> None:
    assert parse_size("1MiB") == 1024 * 1024
    assert parse_size("512KiB") == 512 * 1024
    assert parse_size("4096") == 4096
    assert parse_size("16MiB") == 16 * 1024 * 1024
    assert parse_seconds("30s") == 30.0
    assert parse_seconds("2.5") == 2.5
    assert parse_seconds("1m") == 60.0
    with pytest.raises(ConfigError):
        parse_size("10 parsecs")
    with pytest.raises(ConfigError):
        parse_seconds("soon")


def test_out_under_the_mount_exits_two(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    mount = tmp_path / "mnt"
    mount.mkdir()
    media = make_media(tmp_path)
    code = main(["run", "--files", str(media), "--mount", str(mount), "--out", str(mount / "x")])
    assert code == 2
    assert "config error" in capsys.readouterr().err


def test_a_missing_file_exits_two(tmp_path: Path) -> None:
    code = main(["run", "--files", str(tmp_path / "nope.mkv"), "--out", str(tmp_path / "out")])
    assert code == 2


def test_an_oversized_chunk_exits_two(tmp_path: Path) -> None:
    media = make_media(tmp_path)
    code = main(["run", "--files", str(media), "--chunk", "17MiB", "--out", str(tmp_path / "o")])
    assert code == 2


def test_resume_not_below_buffer_ahead_exits_two(tmp_path: Path) -> None:
    media = make_media(tmp_path)
    code = main(
        [
            "run",
            "--files",
            str(media),
            "--buffer-ahead",
            "2s",
            "--resume",
            "2s",
            "--out",
            str(tmp_path / "o"),
        ]
    )
    assert code == 2


def test_one_stream_end_to_end_passes_and_prints_the_report(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    media = make_media(tmp_path)
    code = main(
        [
            "run",
            "--files",
            str(media),
            "--bitrate-mbps",
            "8",
            "--duration",
            "1",
            "--startup",
            "0.1s",
            "--buffer-ahead",
            "1s",
            "--resume",
            "0.1s",
            "--chunk",
            "64KiB",
            "--stagger",
            "0s",
            "--mount",
            str(tmp_path / "mnt"),
            "--out",
            str(tmp_path / "out"),
            "--api",
            "",
        ]
    )
    assert code == 0
    printed = capsys.readouterr().out
    assert "BEGIN NZBVFS-BENCH REPORT" in printed
    assert "END" in printed
    assert "a.mkv" in printed
    assert list((tmp_path / "out" / "runs").glob("*/report.json"))
