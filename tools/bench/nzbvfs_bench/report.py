"""Report v1: report.json, the summary table and the delimited JSON block (design section 3.7).

Discovery, health and metrics are null when the run did not discover or scrape anything (for
example, a run with --files and --api "").
"""

from __future__ import annotations

import json
import os
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from nzbvfs_bench.player import StreamResult
from nzbvfs_bench.stats import latency_summary, throughput_mbps

SCHEMA = "nzbvfs-bench/report"
SCHEMA_VERSION = 1
BEGIN_MARKER = "----- BEGIN NZBVFS-BENCH REPORT -----"
END_MARKER = "----- END -----"
_COLUMNS = (
    "stream",
    "file",
    "ttfb_s",
    "startup_s",
    "p50_ms",
    "p99_ms",
    "underruns",
    "underrun_s",
    "MB/s",
    "verdict",
)


def build_report(
    *,
    run_id: str,
    seed: int,
    started_at: str,
    finished_at: str,
    outcome: str,
    abort_reason: str | None,
    exit_code: int,
    config: dict[str, Any],
    environment: dict[str, Any],
    results: Sequence[StreamResult],
    bitrate_sources: Sequence[str] | None = None,
    discovery: dict[str, Any] | None = None,
    health: dict[str, Any] | None = None,
    metrics: dict[str, Any] | None = None,
    metrics_level: str | None = None,
) -> dict[str, Any]:
    """`metrics_level` None means no API scrape was configured, so the TTFB cold check is off."""
    sources = list(bitrate_sources) if bitrate_sources is not None else None
    return {
        "schema": SCHEMA,
        "schema_version": SCHEMA_VERSION,
        "run": {
            "run_id": run_id,
            "seed": seed,
            "started_at": started_at,
            "finished_at": finished_at,
            "outcome": outcome,
            "abort_reason": abort_reason,
            "exit_code": exit_code,
        },
        "config": config,
        "environment": environment,
        "discovery": discovery,
        "health": health,
        "metrics": metrics,
        "aggregate": aggregate(results),
        "streams": [
            stream_record(
                index,
                result,
                bitrate_source=sources[index] if sources is not None else "flag",
                metrics_level=metrics_level,
            )
            for index, result in enumerate(results)
        ],
    }


WARM_TTFB_S = 0.05
CACHE_LEVEL = "fetch+cache"


def _suspect_warm(result: StreamResult, metrics_level: str | None) -> bool | None:
    """Without cache counters a first byte under 50 ms suggests the read was served warm."""
    if metrics_level is None or metrics_level == CACHE_LEVEL:
        return None
    return result.ttfb_s is not None and result.ttfb_s < WARM_TTFB_S


def stream_record(
    index: int,
    result: StreamResult,
    *,
    bitrate_source: str = "flag",
    metrics_level: str | None = None,
) -> dict[str, Any]:
    return {
        "index": index,
        "file": result.path,
        "file_size": result.file_size,
        "bitrate_bps": result.bitrate_bps,
        "bitrate_source": bitrate_source,
        "start_offset": result.start_offset,
        "window": list(result.window) if result.window is not None else None,
        "window_cut": result.window_cut,
        "read_ranges": [list(span) for span in result.read_ranges],
        "elapsed_s": result.elapsed_s,
        "ttfb_s": result.ttfb_s,
        "startup_s": result.startup_s,
        "read_latency_s": latency_summary(result.latencies_s),
        "reads": result.reads,
        "bytes": result.bytes_read,
        "throughput_MBps": throughput_mbps(result.bytes_read, result.elapsed_s),
        "played_s": result.played_s,
        "underruns": len(result.underruns),
        "underrun_s": result.underrun_s,
        "underrun_events": [
            {"at_s": event.at_s, "duration_s": event.duration_s} for event in result.underruns
        ],
        "seeks": [
            {
                "kind": seek.kind,
                "at_s": seek.at_s,
                "from_offset": seek.from_offset,
                "to_offset": seek.to_offset,
                "latency_s": seek.latency_s,
                "distance_s": seek.distance_s,
                "underruns_after": seek.underruns_after,
                "underrun_s_after": seek.underrun_s_after,
            }
            for seek in result.seeks
        ],
        "errors": dict(sorted(result.errors.items())),
        "suspect_warm": _suspect_warm(result, metrics_level),
        "verdict": result.verdict,
        "failure": result.failure,
        "aborted": result.aborted,
    }


def aggregate(results: Sequence[StreamResult]) -> dict[str, Any]:
    total_bytes = sum(result.bytes_read for result in results)
    elapsed = max((result.elapsed_s for result in results), default=0.0)
    latencies = [value for result in results for value in result.latencies_s]
    errors: dict[str, int] = {}
    for result in results:
        for name, count in result.errors.items():
            errors[name] = errors.get(name, 0) + count
    verdicts = [result.verdict for result in results]
    return {
        "streams": len(results),
        "pass": verdicts.count("pass"),
        "fail": verdicts.count("fail"),
        "aborted": verdicts.count("aborted"),
        "reads": sum(result.reads for result in results),
        "bytes": total_bytes,
        "throughput_MBps": throughput_mbps(total_bytes, elapsed),
        "underruns": sum(len(result.underruns) for result in results),
        "underrun_s": sum(result.underrun_s for result in results),
        "read_latency_s": latency_summary(latencies),
        "errors": dict(sorted(errors.items())),
    }


def write_report(path: Path, report: dict[str, Any]) -> None:
    """Write report.json atomically: a partial file never replaces a complete one."""
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(temporary, path)


def delimited_block(report: dict[str, Any]) -> str:
    """The JSON between BEGIN and END markers, for the pod log."""
    body = json.dumps(report, indent=2, sort_keys=True)
    return "\n".join([BEGIN_MARKER, body, END_MARKER])


def summary_table(report: dict[str, Any]) -> str:
    rows: list[list[str]] = []
    for stream in report["streams"]:
        latency = stream["read_latency_s"]
        rows.append(
            [
                str(stream["index"]),
                Path(stream["file"]).name,
                _seconds(stream["ttfb_s"]),
                _seconds(stream["startup_s"]),
                _milliseconds(latency["p50"]),
                _milliseconds(latency["p99"]),
                str(stream["underruns"]),
                _seconds(stream["underrun_s"]),
                _seconds(stream["throughput_MBps"]),
                stream["verdict"],
            ]
        )
    total = report["aggregate"]
    latency = total["read_latency_s"]
    rows.append(
        [
            "all",
            f"{total['streams']} streams",
            "-",
            "-",
            _milliseconds(latency["p50"]),
            _milliseconds(latency["p99"]),
            str(total["underruns"]),
            _seconds(total["underrun_s"]),
            _seconds(total["throughput_MBps"]),
            f"{total['pass']} pass / {total['fail']} fail / {total['aborted']} aborted",
        ]
    )
    widths = [max(len(_COLUMNS[i]), *(len(row[i]) for row in rows)) for i in range(len(_COLUMNS))]
    lines = [_line(list(_COLUMNS), widths), _line(["-" * w for w in widths], widths)]
    lines.extend(_line(row, widths) for row in rows)
    return "\n".join(lines)


def _line(cells: list[str], widths: list[int]) -> str:
    return "  ".join(cell.ljust(width) for cell, width in zip(cells, widths, strict=True)).rstrip()


def _seconds(value: float | None) -> str:
    return "-" if value is None else f"{value:.3f}"


def _milliseconds(value: float | None) -> str:
    return "-" if value is None else f"{value * 1000:.1f}"
