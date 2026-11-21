"""Percentiles and rates for read latencies and throughput."""

from __future__ import annotations

import math
from collections.abc import Sequence

MEGABYTE = 1_000_000


def percentile(values: Sequence[float], pct: float) -> float | None:
    """Nearest-rank percentile, or None when there are no samples."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(pct / 100 * len(ordered)))
    return ordered[min(rank, len(ordered)) - 1]


def latency_summary(values: Sequence[float]) -> dict[str, float | None]:
    return {
        "p50": percentile(values, 50),
        "p95": percentile(values, 95),
        "p99": percentile(values, 99),
        "max": max(values) if values else None,
    }


def throughput_mbps(total_bytes: int, elapsed_s: float) -> float | None:
    """Decimal megabytes per second, or None for a zero-length stream."""
    if elapsed_s <= 0:
        return None
    return total_bytes / elapsed_s / MEGABYTE
