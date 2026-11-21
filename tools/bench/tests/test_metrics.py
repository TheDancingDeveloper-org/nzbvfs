"""The /health gate and /metrics scrape (T11): today's format, a #35-style format, degrading
cleanly, errors as warnings, deltas, hit ratio, amplification, and a run that scrapes."""

from __future__ import annotations

import http.client
import json
import threading
from pathlib import Path
from typing import Any

import pytest

from fakes import PacedReader
from nzbvfs_bench.metrics import (
    ApiMonitor,
    metrics_level,
    parse_prometheus,
    summarise_health,
    summarise_metrics,
)
from nzbvfs_bench.player import PlayConfig, StreamResult
from nzbvfs_bench.report import build_report
from nzbvfs_bench.runner import Runner, RunSpec

MB = 1_000_000
TODAY = """\
# HELP nzbvfs_sab_requests_total HTTP requests handled by the SAB API.
# TYPE nzbvfs_sab_requests_total counter
nzbvfs_sab_requests_total 7
# HELP nzbvfs_sab_bytes_served_total Response bytes written to clients.
# TYPE nzbvfs_sab_bytes_served_total counter
nzbvfs_sab_bytes_served_total 4096
# HELP nzbvfs_repair_attempts_total PAR2 repairs started.
# TYPE nzbvfs_repair_attempts_total counter
nzbvfs_repair_attempts_total 0
"""
HEALTH_OK = json.dumps(
    {
        "status": "ok",
        "pool": {"state": "configured", "servers": 1},
        "mount": {"path": "/mnt/nzbvfs", "mounted": True},
        "cache": {"used_bytes": 10, "budget_bytes": 100},
    }
)


def numbered(fetch: int, hits: int, misses: int) -> str:
    """A #35-style page: fetch bytes, and cache hits and misses with a label."""
    return (
        f"nzbvfs_sab_requests_total 9\n"
        f"nzbvfs_fetch_bytes_total {fetch}\n"
        f'nzbvfs_cache_hits_total{{tier="segment"}} {hits}\n'
        f'nzbvfs_cache_misses_total{{tier="segment"}} {misses}\n'
    )


def test_t11_prometheus_sums_labels_and_skips_comments() -> None:
    values = parse_prometheus(numbered(100, 3, 4) + 'nzbvfs_cache_hits_total{tier="x"} 2\n')
    assert values["nzbvfs_cache_hits_total"] == 5
    assert values["nzbvfs_fetch_bytes_total"] == 100
    assert "# TYPE" not in " ".join(values)


def test_t11_the_level_is_sab_repair_today_and_fetch_cache_once_35_lands() -> None:
    assert metrics_level(parse_prometheus(TODAY)) == "sab+repair"
    assert metrics_level(parse_prometheus(numbered(1, 1, 1))) == "fetch+cache"
    assert metrics_level({}) == "none"


def test_t11_the_health_gate_needs_ok_mounted_and_configured() -> None:
    assert summarise_health(200, HEALTH_OK)["gate_ok"] is True
    degraded = json.loads(HEALTH_OK) | {"status": "degraded", "mount": {"mounted": False}}
    assert summarise_health(503, json.dumps(degraded))["gate_ok"] is False
    unconfigured = json.loads(HEALTH_OK) | {"pool": {"state": "unconfigured", "servers": 0}}
    assert summarise_health(200, json.dumps(unconfigured))["gate_ok"] is False
    assert summarise_health(200, "<html>")["gate_ok"] is False


def test_t11_an_unreachable_api_is_a_warning_not_an_error() -> None:
    def refuse(url: str, timeout: float) -> tuple[int, str]:
        raise ConnectionRefusedError(111, "refused")

    monitor = ApiMonitor("http://127.0.0.1:9", fetch=refuse)
    health = monitor.health()
    assert health == {"reachable": False, "gate_ok": None}
    assert monitor.scrape() is None
    assert any("unreachable" in warning for warning in monitor.warnings)


def test_t11_a_metrics_error_status_or_a_broken_connection_is_a_warning() -> None:
    def broken(url: str, timeout: float) -> tuple[int, str]:
        if url.endswith("/metrics"):
            raise http.client.RemoteDisconnected("gone")
        return 404, "nope"

    monitor = ApiMonitor("http://api", fetch=broken)
    assert monitor.scrape() is None
    assert any("unreachable at /metrics" in w for w in monitor.warnings)


def test_t11_a_404_metrics_answer_is_a_warning() -> None:
    monitor = ApiMonitor("http://api", fetch=lambda url, timeout: (404, "nope"))
    assert monitor.scrape() is None
    assert monitor.warnings == ["/metrics answered HTTP 404"]


def test_t11_deltas_amplification_and_hit_ratio_from_two_scrapes() -> None:
    before = parse_prometheus(numbered(1_000, 10, 90))
    after = parse_prometheus(numbered(3_000, 40, 160))
    summary = summarise_metrics(
        before, after, [], stream_bytes=1_000, level="fetch+cache", warnings=[]
    )
    assert summary["delta"]["nzbvfs_fetch_bytes_total"] == 2_000
    assert summary["amplification"] == pytest.approx(2.0)
    assert summary["cache_hit_ratio"] == pytest.approx(0.30)
    assert any("hit ratio" in w and "cold" in w for w in summary["warnings"])


def test_t11_a_cold_run_has_no_hit_ratio_warning() -> None:
    before = parse_prometheus(numbered(0, 0, 0))
    after = parse_prometheus(numbered(500, 1, 99))
    summary = summarise_metrics(
        before, after, [], stream_bytes=500, level="fetch+cache", warnings=[]
    )
    assert summary["cache_hit_ratio"] == pytest.approx(0.01)
    assert summary["warnings"] == []


def test_t11_without_counters_the_derived_fields_are_null() -> None:
    summary = summarise_metrics(None, None, [], stream_bytes=10, level="none", warnings=["x"])
    assert summary["cache_hit_ratio"] is None
    assert summary["amplification"] is None
    assert summary["delta"] == {}
    assert summary["warnings"] == ["x"]


def test_t11_suspect_warm_uses_the_first_byte_only_without_cache_counters() -> None:
    fast = StreamResult(path="a.mkv", file_size=10, bitrate_bps=1.0, ttfb_s=0.01)
    slow = StreamResult(path="b.mkv", file_size=10, bitrate_bps=1.0, ttfb_s=0.2)

    def suspect(result: StreamResult, level: str | None) -> Any:
        report = build_report(
            run_id="x",
            seed=0,
            started_at="",
            finished_at="",
            outcome="pass",
            abort_reason=None,
            exit_code=0,
            config={},
            environment={},
            results=[result],
            metrics_level=level,
        )
        return report["streams"][0]["suspect_warm"]

    assert suspect(fast, "sab+repair") is True
    assert suspect(slow, "sab+repair") is False
    assert suspect(fast, "fetch+cache") is None  # the hit ratio decides instead
    assert suspect(fast, None) is None  # no scrape configured


def test_wi4446_a_35_style_scrape_sets_the_report_level_not_null() -> None:
    """The report carries `level` (it was `metrics_level`, so a reader of `level` got null)."""
    monitor = ApiMonitor("http://api", fetch=lambda url, timeout: (200, numbered(1000, 5, 5)))
    before = monitor.scrape()
    after = monitor.scrape()
    summary = summarise_metrics(
        before,
        after,
        [],
        stream_bytes=1000,
        level=monitor.level,
        warnings=list(monitor.warnings),
    )
    assert summary["level"] == "fetch+cache"
    assert "metrics_level" not in summary


class _FakeApi:
    """Serves /health as ok, and /metrics with a request count that grows with each scrape."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.scrapes = 0

    def __call__(self, url: str, timeout: float) -> tuple[int, str]:
        if url.endswith("/health"):
            return 200, HEALTH_OK
        with self._lock:
            self.scrapes += 1
            count = self.scrapes
        return 200, TODAY.replace(
            "nzbvfs_sab_requests_total 7", f"nzbvfs_sab_requests_total {count}"
        )


def test_t11_a_run_scrapes_before_during_and_after_into_the_report(tmp_path: Path) -> None:
    paths = []
    for index in range(2):
        path = tmp_path / f"r{index}.mkv"
        with path.open("wb") as handle:
            handle.truncate(1024 * 1024)
        paths.append(str(path))
    readers = [PacedReader(path, rate_bps=20 * MB) for path in paths]
    api = _FakeApi()
    monitor = ApiMonitor("http://api", fetch=api)
    health_before = monitor.health()
    play = PlayConfig(
        bitrate_bps=MB,
        duration_s=1.0,
        chunk_bytes=64 * 1024,
        buffer_ahead_s=3.0,
        startup_s=0.5,
        resume_s=0.5,
        seed=1,
    )
    spec = RunSpec(
        readers=readers,
        paths=paths,
        play=play,
        out_dir=tmp_path / "out",
        budget_s=60,
        config={},
        environment={},
        run_id="t11",
        health_before=health_before,
        monitor=monitor,
        metrics_interval_s=0.05,
    )
    try:
        outcome = Runner(spec).run()
    finally:
        for reader in readers:
            reader.close()

    report = outcome.report
    assert report["health"]["after"]["gate_ok"] is True
    assert report["health"]["warnings"] == []
    metrics = report["metrics"]
    assert metrics["level"] == "sab+repair"
    assert metrics["before"]["nzbvfs_sab_requests_total"] == 1
    assert metrics["after"]["nzbvfs_sab_requests_total"] > 1
    assert metrics["delta"]["nzbvfs_sab_requests_total"] > 0
    assert metrics["amplification"] is None  # no fetch counter on this build
    assert len(metrics["timeline"]) >= 2
    assert all(s["suspect_warm"] is not None for s in report["streams"])
    assert report["discovery"] is None


def test_t11_a_run_whose_api_is_down_still_completes(tmp_path: Path) -> None:
    def refuse(url: str, timeout: float) -> tuple[int, str]:
        raise OSError("no route")

    path = tmp_path / "r.mkv"
    with path.open("wb") as handle:
        handle.truncate(1024 * 1024)
    readers = [PacedReader(str(path), rate_bps=20 * MB)]
    monitor = ApiMonitor("http://api", fetch=refuse)
    play = PlayConfig(
        bitrate_bps=MB,
        duration_s=0.5,
        chunk_bytes=64 * 1024,
        buffer_ahead_s=3.0,
        startup_s=0.2,
        resume_s=0.2,
        seed=1,
    )
    spec = RunSpec(
        readers=readers,
        paths=[str(path)],
        play=play,
        out_dir=tmp_path / "out",
        budget_s=60,
        run_id="t11b",
        monitor=monitor,
        metrics_interval_s=0.05,
    )
    try:
        outcome = Runner(spec).run()
    finally:
        readers[0].close()
    assert outcome.exit_code == 0
    assert outcome.report["metrics"]["before"] is None
    assert outcome.report["metrics"]["level"] == "none"
    assert any("unreachable" in w for w in outcome.report["metrics"]["warnings"])
    # No cache counters: the TTFB rule decides, so the flag is a real boolean, not null.
    assert isinstance(outcome.report["streams"][0]["suspect_warm"], bool)
