"""Runs the streams on threads, writes streams.jsonl and the report (design sections 3.2, 3.7).

One thread per stream. A flusher thread appends a snapshot of every stream to
streams.jsonl every flush interval, so a run killed mid-way still leaves data behind.
"""

from __future__ import annotations

import json
import threading
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any

from nzbvfs_bench.player import MountLost, PlayConfig, RealClock, StreamPlayer
from nzbvfs_bench.reader import Reader
from nzbvfs_bench.report import build_report, write_report

EXIT_PASS = 0
EXIT_FAIL = 1
EXIT_CONFIG = 2
EXIT_ABORTED = 3
FLUSH_INTERVAL_S = 10.0
GRACE_S = 5.0
POLL_S = 0.1


@dataclass
class RunSpec:
    readers: Sequence[Reader]
    paths: Sequence[str]
    play: PlayConfig
    out_dir: Path
    budget_s: float
    stagger_s: float = 0.0
    config: dict[str, Any] = field(default_factory=dict)
    environment: dict[str, Any] = field(default_factory=dict)
    flush_interval_s: float = FLUSH_INTERVAL_S
    run_id: str | None = None


@dataclass(frozen=True)
class RunOutcome:
    exit_code: int
    report: dict[str, Any]
    report_path: Path


class Runner:
    """One run: N streams on N threads, snapshots every flush interval, then the report."""

    def __init__(self, spec: RunSpec) -> None:
        if not spec.readers or len(spec.readers) != len(spec.paths):
            raise ValueError("need one reader per path, and at least one stream")
        self._spec = spec
        self.run_id = spec.run_id or uuid.uuid4().hex[:12]
        self._stop_event = threading.Event()
        self._stop_reason: str | None = None
        self._t0 = 0.0
        self._players = [
            StreamPlayer(
                reader,
                path,
                replace(spec.play, seed=spec.play.seed + index),
                clock=RealClock(),
                stop=self._stop_event.is_set,
            )
            for index, (reader, path) in enumerate(zip(spec.readers, spec.paths, strict=True))
        ]

    def request_stop(self, reason: str) -> None:
        """Ask every stream to stop. The first reason given is the one reported.

        Safe to call from a signal handler: it sets a flag and an event, and takes no lock.
        """
        if self._stop_reason is None:
            self._stop_reason = reason
        self._stop_event.set()

    def run(self) -> RunOutcome:
        spec = self._spec
        run_dir = spec.out_dir / "runs" / self.run_id
        run_dir.mkdir(parents=True, exist_ok=True)
        started = datetime.now(UTC)
        self._t0 = time.monotonic()
        threads = [
            threading.Thread(
                target=self._stream, args=(index,), name=f"stream-{index}", daemon=True
            )
            for index in range(len(self._players))
        ]
        flusher = threading.Thread(
            target=self._flush_loop, args=(run_dir / "streams.jsonl",), name="flusher", daemon=True
        )
        for thread in [*threads, flusher]:
            thread.start()
        deadline = self._t0 + spec.budget_s
        while True:
            alive = [thread for thread in threads if thread.is_alive()]
            if not alive:
                break
            if time.monotonic() >= deadline:
                self.request_stop("deadline")
                break
            alive[0].join(POLL_S)
        grace_end = time.monotonic() + GRACE_S
        for thread in threads:
            thread.join(max(0.0, grace_end - time.monotonic()))
        self._stop_event.set()
        flusher.join(GRACE_S)
        finished = datetime.now(UTC)

        exit_code, abort_reason, outcome = self._verdict()
        report = build_report(
            run_id=self.run_id,
            seed=spec.play.seed,
            started_at=started.isoformat(),
            finished_at=finished.isoformat(),
            outcome=outcome,
            abort_reason=abort_reason,
            exit_code=exit_code,
            config=spec.config,
            environment=spec.environment,
            results=[player.result for player in self._players],
        )
        report_path = run_dir / "report.json"
        write_report(report_path, report)
        return RunOutcome(exit_code=exit_code, report=report, report_path=report_path)

    # ----- threads ------------------------------------------------------------------

    def _stream(self, index: int) -> None:
        player = self._players[index]
        stagger = self._spec.stagger_s
        if index and stagger > 0 and self._stop_event.wait(index * stagger):
            player.result.aborted = True
            return
        try:
            player.run()
        except MountLost:
            self.request_stop("mount lost")
        except Exception as exc:  # one broken stream must not stop the others
            player.result.failure = f"internal error: {type(exc).__name__}: {exc}"

    def _flush_loop(self, path: Path) -> None:
        with path.open("w", encoding="utf-8") as handle:
            while not self._stop_event.wait(self._spec.flush_interval_s):
                self._write_snapshot(handle)
            self._write_snapshot(handle)

    def _write_snapshot(self, handle: IO[str]) -> None:
        elapsed = round(time.monotonic() - self._t0, 3)
        for index, player in enumerate(self._players):
            line = {"t_s": elapsed, "stream": index, **player.snapshot()}
            handle.write(json.dumps(line, sort_keys=True) + "\n")
        handle.flush()

    # ----- outcome ------------------------------------------------------------------

    def _verdict(self) -> tuple[int, str | None, str]:
        """Exit 3 for an abort, exit 1 for any stream that failed, else exit 0."""
        if self._stop_reason is not None:
            return EXIT_ABORTED, self._stop_reason, "aborted"
        if any(player.result.verdict != "pass" for player in self._players):
            return EXIT_FAIL, None, "fail"
        return EXIT_PASS, None, "pass"
