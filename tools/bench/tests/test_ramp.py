"""WI-4446: scripts/ramp.sh runs each step against one out dir, goes on past exit 1 (underrun)
and stops on exit 2 or 3, passing the code on."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "ramp.sh"


def fake_bench(tmp_path: Path, codes: dict[str, int]) -> Path:
    """A stand-in for `python -m nzbvfs_bench`: logs its arguments, exits with codes[streams]."""
    log = tmp_path / "calls.log"
    # Arguments are: run --streams N --out DIR, so the stream count is $3.
    lines = ["#!/bin/sh", f'echo "$*" >> "{log}"', 'case "$3" in']
    for streams, code in codes.items():
        lines.append(f"  {streams}) exit {code} ;;")
    lines += ["  *) exit 0 ;;", "esac"]
    path = tmp_path / "fake-bench.sh"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    path.chmod(0o755)
    return path


def run_ramp(tmp_path: Path, codes: dict[str, int], steps: str) -> tuple[int, list[str]]:
    bench = fake_bench(tmp_path, codes)
    env = {
        **os.environ,
        "BENCH": f"sh {bench}",
        "NZBVFS_BENCH_OUT": str(tmp_path / "out"),
        "STEPS": steps,
    }
    completed = subprocess.run(
        ["sh", str(SCRIPT)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    log = tmp_path / "calls.log"
    calls = log.read_text(encoding="utf-8").splitlines() if log.exists() else []
    return completed.returncode, calls


def test_an_underrun_step_does_not_stop_the_ramp(tmp_path: Path) -> None:
    code, calls = run_ramp(tmp_path, {"4": 1}, "2 4 8")
    assert code == 0
    assert [c.split()[2] for c in calls] == ["2", "4", "8"]
    assert all("--out" in c for c in calls)


def test_a_no_room_or_config_step_stops_the_ramp_with_its_code(tmp_path: Path) -> None:
    code, calls = run_ramp(tmp_path, {"4": 2}, "2 4 8 12")
    assert code == 2
    assert [c.split()[2] for c in calls] == ["2", "4"]  # never reached 8


def test_an_aborted_step_stops_the_ramp_with_exit_three(tmp_path: Path) -> None:
    code, calls = run_ramp(tmp_path, {"2": 3}, "2 4")
    assert code == 3
    assert [c.split()[2] for c in calls] == ["2"]


def test_the_default_steps_are_2_4_8_12(tmp_path: Path) -> None:
    bench = fake_bench(tmp_path, {})
    env = {
        **os.environ,
        "BENCH": f"sh {bench}",
        "NZBVFS_BENCH_OUT": str(tmp_path / "out"),
    }
    env.pop("STEPS", None)
    subprocess.run(["sh", str(SCRIPT)], env=env, check=True, timeout=60)
    calls = (tmp_path / "calls.log").read_text(encoding="utf-8").splitlines()
    assert [c.split()[2] for c in calls] == ["2", "4", "8", "12"]


def test_the_script_is_posix_sh_and_parses(tmp_path: Path) -> None:
    completed = subprocess.run(
        ["sh", "-n", str(SCRIPT)], capture_output=True, text=True, check=False
    )
    assert completed.returncode == 0, completed.stderr
