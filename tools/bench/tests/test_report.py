"""Report v1: schema, JSON round trip, summary table, delimited block and percentiles (T7)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from nzbvfs_bench.player import StreamResult, Underrun
from nzbvfs_bench.report import (
    BEGIN_MARKER,
    END_MARKER,
    build_report,
    delimited_block,
    summary_table,
    write_report,
)
from nzbvfs_bench.stats import latency_summary, percentile


def sample_report() -> dict[str, Any]:
    clean = StreamResult(
        path="/mnt/nzbvfs/library/a.mkv",
        file_size=10_000_000,
        bitrate_bps=2_500_000,
        elapsed_s=10.0,
        ttfb_s=0.2,
        startup_s=1.5,
        latencies_s=[0.1, 0.2, 0.3],
        reads=3,
        bytes_read=3_000_000,
        played_s=8.0,
    )
    stalled = StreamResult(
        path="/mnt/nzbvfs/library/b.mkv",
        file_size=10_000_000,
        bitrate_bps=2_500_000,
        elapsed_s=10.0,
        startup_s=2.0,
        latencies_s=[0.5],
        reads=1,
        bytes_read=1_000_000,
        played_s=7.0,
        underruns=[Underrun(at_s=5.0, duration_s=1.25)],
        errors={"EIO": 1},
    )
    return build_report(
        run_id="abc123",
        seed=1,
        started_at="2026-11-21T06:00:00+00:00",
        finished_at="2026-11-21T06:00:10+00:00",
        outcome="fail",
        abort_reason=None,
        exit_code=1,
        config={"streams": 2},
        environment={"node": "winrarhost", "fstype": None},
        results=[clean, stalled],
    )


def test_report_v1_has_the_fixed_schema_and_null_b2_fields() -> None:
    report = sample_report()
    assert report["schema"] == "nzbvfs-bench/report"
    assert report["schema_version"] == 1
    assert report["discovery"] is None
    assert report["health"] is None
    assert report["metrics"] is None
    assert report["run"]["exit_code"] == 1
    assert [s["verdict"] for s in report["streams"]] == ["pass", "fail"]
    assert report["streams"][1]["underrun_events"] == [{"at_s": 5.0, "duration_s": 1.25}]
    assert report["streams"][1]["errors"] == {"EIO": 1}
    assert report["streams"][0]["suspect_warm"] is None
    assert report["aggregate"]["pass"] == 1
    assert report["aggregate"]["fail"] == 1
    assert report["aggregate"]["underruns"] == 1


def test_report_survives_a_json_round_trip(tmp_path: Path) -> None:
    report = sample_report()
    path = tmp_path / "report.json"
    write_report(path, report)
    assert json.loads(path.read_text(encoding="utf-8")) == report
    assert not path.with_name("report.json.tmp").exists()


def test_delimited_block_is_parseable_between_the_markers() -> None:
    report = sample_report()
    lines = delimited_block(report).splitlines()
    assert lines[0] == BEGIN_MARKER
    assert lines[-1] == END_MARKER
    assert json.loads("\n".join(lines[1:-1])) == report


def test_summary_table_has_a_header_one_row_per_stream_and_an_aggregate_row() -> None:
    table = summary_table(sample_report()).splitlines()
    assert table[0].startswith("stream")
    assert set(table[1]) == {"-", " "}
    assert len(table) == 2 + 2 + 1
    assert "a.mkv" in table[2]
    assert "b.mkv" in table[3]
    assert table[-1].startswith("all")
    assert "1 pass / 1 fail / 0 aborted" in table[-1]


def test_nearest_rank_percentiles() -> None:
    values = [float(v) for v in range(1, 101)]
    assert percentile(values, 50) == 50.0
    assert percentile(values, 99) == 99.0
    assert percentile(values, 100) == 100.0
    assert percentile([], 50) is None
    summary = latency_summary(values)
    assert summary["p95"] == 95.0
    assert summary["max"] == 100.0
    assert latency_summary([])["max"] is None
