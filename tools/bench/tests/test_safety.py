"""Safety guards: T12 (design section 3.8)."""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from nzbvfs_bench import reader as reader_module
from nzbvfs_bench.reader import FileReader
from nzbvfs_bench.safety import (
    SafetyError,
    assert_read_only,
    check_chunk,
    check_out_dir,
    harness_deadline_s,
)


def test_files_are_opened_read_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = tmp_path / "x.bin"
    target.write_bytes(b"abc")
    real_open = os.open
    flags_seen: list[int] = []

    def recording_open(path: str, flags: int, *args: object, **kwargs: object) -> int:
        flags_seen.append(flags)
        return real_open(path, flags, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(reader_module.os, "open", recording_open)
    reader = FileReader(str(target))
    try:
        assert reader.pread(0, 2) == b"ab"
    finally:
        reader.close()
    assert flags_seen == [os.O_RDONLY]


def test_a_writable_open_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = tmp_path / "x.bin"
    target.write_bytes(b"abc")
    monkeypatch.setattr(reader_module, "READ_FLAGS", os.O_RDWR)
    with pytest.raises(SafetyError):
        FileReader(str(target))
    with pytest.raises(SafetyError):
        assert_read_only(os.O_WRONLY)


def test_out_under_the_mount_is_refused(tmp_path: Path) -> None:
    mount = tmp_path / "mnt"
    mount.mkdir()
    with pytest.raises(SafetyError):
        check_out_dir(mount, mount)
    with pytest.raises(SafetyError):
        check_out_dir(mount / "deep" / "out", mount)
    check_out_dir(tmp_path / "out", mount)  # a sibling of the mount is fine


def test_harness_deadline_is_duration_plus_a_fixed_margin() -> None:
    assert harness_deadline_s(300) == 420
    assert harness_deadline_s(600) == 720


def test_chunk_is_capped_at_sixteen_mebibytes() -> None:
    check_chunk(16 * 1024 * 1024)
    with pytest.raises(SafetyError):
        check_chunk(16 * 1024 * 1024 + 1)
    with pytest.raises(SafetyError):
        check_chunk(0)
