"""Real-time runs: T6, plus the exit codes for pass, fail, abort and deadline.

These use the real clock on small sparse files. The assertions check outcomes (verdicts,
exit codes, report contents), never elapsed time. The only waits are on events set by
the code under test, with a timeout.
"""

from __future__ import annotations

import json
import threading
from collections.abc import Callable
from pathlib import Path

from fakes import PacedReader
from nzbvfs_bench.player import PlayConfig
from nzbvfs_bench.runner import EXIT_ABORTED, EXIT_FAIL, EXIT_PASS, Runner, RunSpec

MB = 1_000_000
STREAMS = 12
MEDIA_BYTES = 4 * 1024 * 1024


def make_files(root: Path, count: int, size: int) -> list[str]:
    paths = []
    for index in range(count):
        path = root / f"release-{index:02d}.mkv"
        with path.open("wb") as handle:
            handle.truncate(size)  # sparse: reads return zeros, which is all the player needs
        paths.append(str(path))
    return paths


def make_spec(
    root: Path,
    paths: list[str],
    *,
    rate_bps: float,
    duration_s: float,
    budget_s: float,
    on_read: Callable[[], None] | None = None,
) -> RunSpec:
    readers = [PacedReader(path, rate_bps=rate_bps, on_read=on_read) for path in paths]
    play = PlayConfig(
        bitrate_bps=MB,
        duration_s=duration_s,
        chunk_bytes=64 * 1024,
        buffer_ahead_s=3.0,
        startup_s=0.5,
        resume_s=0.5,
        seek="none",
        seed=3,
    )
    return RunSpec(
        readers=readers,
        paths=paths,
        play=play,
        out_dir=root / "out",
        budget_s=budget_s,
        stagger_s=0.0,
        config={"streams": len(paths)},
        environment={"test": True},
        run_id="t6",
    )


def close_all(spec: RunSpec) -> None:
    for reader in spec.readers:
        reader.close()


def test_t6_twelve_real_time_streams_pass_and_write_the_report(tmp_path: Path) -> None:
    paths = make_files(tmp_path, STREAMS, MEDIA_BYTES)
    spec = make_spec(tmp_path, paths, rate_bps=20 * MB, duration_s=1.5, budget_s=60)
    try:
        outcome = Runner(spec).run()
    finally:
        close_all(spec)

    assert outcome.exit_code == EXIT_PASS
    report = outcome.report
    assert report["run"]["outcome"] == "pass"
    assert report["run"]["abort_reason"] is None
    assert len(report["streams"]) == STREAMS
    assert all(s["reads"] > 0 for s in report["streams"])
    assert all(s["underruns"] == 0 and s["verdict"] == "pass" for s in report["streams"])
    assert report["discovery"] is None
    assert report["metrics"] is None
    assert json.loads(outcome.report_path.read_text(encoding="utf-8")) == report
    snapshots = (outcome.report_path.parent / "streams.jsonl").read_text().splitlines()
    assert len(snapshots) >= STREAMS


def test_t6_stop_request_mid_run_writes_a_partial_report(tmp_path: Path) -> None:
    paths = make_files(tmp_path, STREAMS, MEDIA_BYTES)
    first_read = threading.Event()
    spec = make_spec(
        tmp_path,
        paths,
        rate_bps=20 * MB,
        duration_s=30.0,
        budget_s=120,
        on_read=first_read.set,
    )
    runner = Runner(spec)
    results: list[object] = []
    thread = threading.Thread(target=lambda: results.append(runner.run()))
    try:
        thread.start()
        assert first_read.wait(timeout=10)
        runner.request_stop("signal")
        thread.join(timeout=30)
    finally:
        close_all(spec)

    assert not thread.is_alive()
    (outcome,) = results
    assert outcome.exit_code == EXIT_ABORTED
    report = outcome.report
    assert report["run"]["outcome"] == "aborted"
    assert report["run"]["abort_reason"] == "signal"
    assert all(s["aborted"] for s in report["streams"])
    assert all(s["elapsed_s"] < 30 for s in report["streams"])
    assert outcome.report_path.exists()
    assert (outcome.report_path.parent / "streams.jsonl").stat().st_size > 0


def test_harness_deadline_aborts_with_exit_three(tmp_path: Path) -> None:
    paths = make_files(tmp_path, 2, MEDIA_BYTES)
    spec = make_spec(tmp_path, paths, rate_bps=20 * MB, duration_s=30.0, budget_s=0.5)
    try:
        outcome = Runner(spec).run()
    finally:
        close_all(spec)
    assert outcome.exit_code == EXIT_ABORTED
    assert outcome.report["run"]["abort_reason"] == "deadline"


def test_a_reader_slower_than_the_startup_burst_fails_with_exit_one(tmp_path: Path) -> None:
    # Startup needs 0.5 MB at 100 kB/s, which is 5 s; the run lasts 1.5 s.
    paths = make_files(tmp_path, 2, 1024 * 1024)
    spec = make_spec(tmp_path, paths, rate_bps=100_000, duration_s=1.5, budget_s=60)
    try:
        outcome = Runner(spec).run()
    finally:
        close_all(spec)
    assert outcome.exit_code == EXIT_FAIL
    assert outcome.report["run"]["outcome"] == "fail"
    assert all(s["failure"] == "startup never completed" for s in outcome.report["streams"])
