"""WI-4446: the ledger admin CLI (show, backup, prune, reset) and the hint in the error that
sends an operator to it. Every change backs the ledger up first, and a write refuses while a
run holds the lock."""

from __future__ import annotations

import json
import random
from pathlib import Path

import pytest

from nzbvfs_bench.cli import main
from nzbvfs_bench.discover import MIN_RELEASE_BYTES
from nzbvfs_bench.ledger import Ledger, backup_ledger, ledger_lock


def sparse(path: Path, size: int) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as handle:
        handle.truncate(size)
    return str(path)


def seeded(out: Path, files: list[tuple[str, int]]) -> Path:
    """A ledger with one reservation per (path, size), saved, as an earlier run would leave."""
    out.mkdir(parents=True, exist_ok=True)
    ledger = Ledger(out / "ledger.json")
    for path, size in files:
        ledger.reserve(path, size, 10**6, random.Random(0), "earlier")
    ledger.save()
    return out / "ledger.json"


def backups(out: Path) -> list[Path]:
    return sorted(out.glob("ledger.json.bak-*"))


def test_show_on_a_fresh_out_dir_writes_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = tmp_path / "out"
    assert main(["ledger", "show", "--out", str(out)]) == 0
    assert "no ledger" in capsys.readouterr().out
    assert not out.exists()


def test_show_counts_files_and_reserved_windows(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = tmp_path / "out"
    media = sparse(tmp_path / "mnt" / "a.mkv", MIN_RELEASE_BYTES + 1)
    seeded(out, [(media, MIN_RELEASE_BYTES + 1)])
    assert main(["ledger", "show", "--out", str(out)]) == 0
    text = capsys.readouterr().out
    assert "files 1" in text and "reserved windows 1" in text


def test_backup_copies_the_ledger_aside_and_leaves_it_in_place(tmp_path: Path) -> None:
    out = tmp_path / "out"
    path = seeded(out, [("/mnt/x.mkv", 10**9)])
    before = path.read_bytes()
    assert main(["ledger", "backup", "--out", str(out)]) == 0
    (copy,) = backups(out)
    assert copy.read_bytes() == before
    assert path.read_bytes() == before


def test_backup_without_a_ledger_is_a_no_op_not_a_fake_backup(tmp_path: Path) -> None:
    out = tmp_path / "out"
    assert main(["ledger", "backup", "--out", str(out)]) == 0
    assert backups(out) == []


def test_reset_backs_up_then_forgets_every_reservation(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = tmp_path / "out"
    path = seeded(out, [("/mnt/a.mkv", 10**9), ("/mnt/b.mkv", 10**9)])
    original = path.read_bytes()
    assert main(["ledger", "reset", "--out", str(out)]) == 0
    (copy,) = backups(out)
    assert copy.read_bytes() == original  # the backup holds what was there
    reset = Ledger.load(path)
    assert reset.summary()["files"] == 0
    assert "reset the ledger" in capsys.readouterr().out


def test_reset_replaces_a_corrupt_ledger_and_keeps_its_bytes_in_the_backup(tmp_path: Path) -> None:
    # The case the reset exists for: a ledger that no longer parses must still be resettable.
    out = tmp_path / "out"
    out.mkdir()
    path = out / "ledger.json"
    path.write_text("{ not json", encoding="utf-8")
    assert main(["ledger", "reset", "--out", str(out)]) == 0
    (copy,) = backups(out)
    assert copy.read_text(encoding="utf-8") == "{ not json"
    assert Ledger.load(path).summary()["files"] == 0


def test_reset_one_file_leaves_the_others(tmp_path: Path) -> None:
    out = tmp_path / "out"
    path = seeded(out, [("/mnt/a.mkv", 10**9), ("/mnt/b.mkv", 10**9)])
    assert main(["ledger", "reset", "--out", str(out), "--file", "/mnt/a.mkv"]) == 0
    left = Ledger.load(path)
    assert left.files() == ["/mnt/b.mkv"]
    assert len(backups(out)) == 1


def test_reset_of_a_file_not_in_the_ledger_says_so(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = tmp_path / "out"
    seeded(out, [("/mnt/a.mkv", 10**9)])
    assert main(["ledger", "reset", "--out", str(out), "--file", "/mnt/nope.mkv"]) == 0
    assert "not in the ledger: /mnt/nope.mkv" in capsys.readouterr().out


def test_prune_drops_files_no_longer_on_disk_and_keeps_the_rest(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = tmp_path / "out"
    here = sparse(tmp_path / "mnt" / "here.mkv", MIN_RELEASE_BYTES + 1)
    gone = str(tmp_path / "mnt" / "gone.mkv")
    path = seeded(out, [(here, MIN_RELEASE_BYTES + 1), (gone, 10**9)])
    assert main(["ledger", "prune", "--out", str(out)]) == 0
    assert Ledger.load(path).files() == [here]
    assert len(backups(out)) == 1
    assert "pruned 1 file(s)" in capsys.readouterr().out


def test_prune_with_nothing_missing_writes_no_backup(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = tmp_path / "out"
    here = sparse(tmp_path / "mnt" / "here.mkv", MIN_RELEASE_BYTES + 1)
    seeded(out, [(here, MIN_RELEASE_BYTES + 1)])
    assert main(["ledger", "prune", "--out", str(out)]) == 0
    assert backups(out) == []
    assert "nothing to prune" in capsys.readouterr().out


def test_a_write_refuses_while_a_run_holds_the_lock(tmp_path: Path) -> None:
    out = tmp_path / "out"
    seeded(out, [("/mnt/a.mkv", 10**9)])
    with ledger_lock(out / "ledger.lock"):
        assert main(["ledger", "reset", "--out", str(out)]) == 2
    assert backups(out) == []  # refused before any backup or change


def test_backup_ledger_refuses_to_overwrite_an_existing_backup(tmp_path: Path) -> None:
    from datetime import UTC, datetime

    out = tmp_path / "out"
    path = seeded(out, [("/mnt/a.mkv", 10**9)])
    stamp = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
    first = backup_ledger(path, stamp)
    assert first.name == "ledger.json.bak-20261121T120000Z"
    with pytest.raises(ValueError, match="already exists"):
        backup_ledger(path, stamp)


def test_the_no_room_error_points_at_the_reset_command(tmp_path: Path) -> None:
    from nzbvfs_bench.cli import build_parser, prepare

    out = tmp_path / "out"
    media = sparse(tmp_path / "films" / "Film.mkv", MIN_RELEASE_BYTES + 1)
    seeded(out, [(media, MIN_RELEASE_BYTES + 1)])
    args = build_parser().parse_args(
        ["plan", "--files", media, "--bitrate-source", "flag", "--out", str(out)]
    )
    with pytest.raises(ValueError, match="ledger reset --out"):
        prepare(args, commit=False)


def test_the_ledger_stays_valid_json_after_a_reset(tmp_path: Path) -> None:
    out = tmp_path / "out"
    path = seeded(out, [("/mnt/a.mkv", 10**9)])
    main(["ledger", "reset", "--out", str(out)])
    data = json.loads(path.read_text(encoding="utf-8"))
    assert data["schema"] == "nzbvfs-bench/ledger"
    assert data["files"] == {}
