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

from nzbvfs_bench.ledger import Ledger
from nzbvfs_bench.metrics import ApiMonitor, summarise_metrics
from nzbvfs_bench.player import MountLost, PlayConfig, RealClock, StreamPlayer
from nzbvfs_bench.reader import Reader
from nzbvfs_bench.report import build_report, write_report

EXIT_PASS = 0
EXIT_FAIL = 1
EXIT_CONFIG = 2
EXIT_ABORTED = 3
FLUSH_INTERVAL_S = 10.0
METRICS_INTERVAL_S = 10.0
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
    # Per stream, when set: the measured or flagged bitrate, its source, the reserved cold window
    # [start, end) that confines its reads (§3.4), and whether that window was cut to the span.
    bitrates_bps: Sequence[float] | None = None
    bitrate_sources: Sequence[str] | None = None
    windows: Sequence[tuple[int, int] | None] | None = None
    window_cuts: Sequence[bool] | None = None
    # When set, the ledger gets the ranges the run read, saved at the end of the run (under the
    # ledger lock the caller holds). A run that aborts or runs out of time still records them.
    ledger: Ledger | None = None
    # Discovery facts for the report, the /health pre-flight answer, and the API scraper.
    discovery: dict[str, Any] | None = None
    health_before: dict[str, Any] | None = None
    monitor: ApiMonitor | None = None
    metrics_interval_s: float = METRICS_INTERVAL_S


def _pick(values: Sequence[Any] | None, index: int, default: Any) -> Any:
    return values[index] if values is not None else default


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
                replace(
                    spec.play,
                    seed=spec.play.seed + index,
                    bitrate_bps=_pick(spec.bitrates_bps, index, spec.play.bitrate_bps),
                ),
                clock=RealClock(),
                stop=self._stop_event.is_set,
                window=_pick(spec.windows, index, None),
                window_cut=bool(_pick(spec.window_cuts, index, False)),
            )
            for index, (reader, path) in enumerate(zip(spec.readers, spec.paths, strict=True))
        ]
        self._sources = [
            _pick(spec.bitrate_sources, index, "flag") for index in range(len(self._players))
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
        monitor = spec.monitor
        timeline: list[dict[str, Any]] = []
        before = monitor.scrape() if monitor is not None else None
        if before is not None:
            timeline.append({"t_s": 0.0, "values": before})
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
        helpers = [flusher]
        if monitor is not None:
            helpers.append(
                threading.Thread(
                    target=self._metrics_loop,
                    args=(monitor, timeline),
                    name="metrics",
                    daemon=True,
                )
            )
        for thread in [*threads, *helpers]:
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
        for helper in helpers:
            helper.join(GRACE_S)
        finished = datetime.now(UTC)
        results = [player.result for player in self._players]
        if spec.ledger is not None:
            for result in results:
                spec.ledger.record_reads(
                    result.path, result.file_size, result.read_ranges, self.run_id
                )
            spec.ledger.save()

        health: dict[str, Any] | None = None
        metrics: dict[str, Any] | None = None
        metrics_level: str | None = None
        if monitor is not None:
            # The after-run reads run even when the run aborted: a partial run still gets them.
            after = monitor.scrape()
            health = {
                "before": spec.health_before,
                "after": monitor.health(),
                "warnings": list(monitor.warnings),
            }
            metrics = summarise_metrics(
                before,
                after,
                timeline,
                stream_bytes=sum(result.bytes_read for result in results),
                level=monitor.level,
                warnings=list(monitor.warnings),
            )
            metrics_level = monitor.level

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
            results=results,
            bitrate_sources=self._sources,
            discovery=spec.discovery,
            health=health,
            metrics=metrics,
            metrics_level=metrics_level,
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

    def _metrics_loop(self, monitor: ApiMonitor, timeline: list[dict[str, Any]]) -> None:
        """Scrape /metrics every interval into the timeline, until the run stops."""
        interval = self._spec.metrics_interval_s
        while not self._stop_event.wait(interval):
            values = monitor.scrape()
            if values is not None:
                timeline.append({"t_s": round(time.monotonic() - self._t0, 3), "values": values})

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
