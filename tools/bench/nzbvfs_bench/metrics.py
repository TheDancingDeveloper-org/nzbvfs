"""The /health pre-flight and the /metrics scrape (design section 3.5).

The API is on the LAN address, not loopback, and serves both paths without a key. The
harness degrades cleanly: an unreachable API, or counters that a build does not expose yet,
are warnings and null report fields, never a failed run. The one hard gate is /health:
the run stops (exit 2) unless it answers ok, with the mount present and the pool configured.
"""

from __future__ import annotations

import http.client
import json
import re
import urllib.error
import urllib.request
from collections.abc import Callable
from typing import Any

HEALTH_PATH = "/health"
METRICS_PATH = "/metrics"
FETCH_TIMEOUT_S = 5.0
# No built-in address: set NZBVFS_BENCH_API or pass --api. Empty turns the scrape off.
DEFAULT_API = ""
USER_AGENT = "nzbvfs-bench"
HIT_RATIO_WARN = 0.10

# The counters the scrape reads. The SAB and repair families are on /metrics today. The
# fetch and cache names are the ones #35 is expected to add; they are NOT verified against
# #35, which is still open. Until a build exposes them, the level stays "sab+repair" or "none".
SAB_PREFIXES = ("nzbvfs_sab_", "nzbvfs_repair_")
FETCH_BYTES = "nzbvfs_fetch_bytes_total"
CACHE_HITS = "nzbvfs_cache_hits_total"
CACHE_MISSES = "nzbvfs_cache_misses_total"
FETCH_CACHE_NAMES = (FETCH_BYTES, CACHE_HITS, CACHE_MISSES)

Fetch = Callable[[str, float], tuple[int, str]]

_SAMPLE = re.compile(r"^([A-Za-z_:][A-Za-z0-9_:]*)(\{[^}]*\})?\s+(\S+)")


def http_fetch(url: str, timeout: float) -> tuple[int, str]:
    """GET a URL: (status, body). HTTP error statuses are returned, not raised."""
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")


def parse_prometheus(text: str) -> dict[str, float]:
    """Sum every sample of each metric name (labels are summed away). Comments are skipped."""
    totals: dict[str, float] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        match = _SAMPLE.match(line)
        if match is None:
            continue
        try:
            value = float(match.group(3))
        except ValueError:
            continue
        name = match.group(1)
        totals[name] = totals.get(name, 0.0) + value
    return totals


def metrics_level(values: dict[str, float]) -> str:
    """Which counter families a build exposes: "fetch+cache", "sab+repair" or "none"."""
    if any(name in values for name in FETCH_CACHE_NAMES):
        return "fetch+cache"
    if any(name.startswith(SAB_PREFIXES) for name in values):
        return "sab+repair"
    return "none"


def summarise_health(status: int, body: str) -> dict[str, Any]:
    """The fields the gate and the report need from a /health answer."""
    try:
        data: Any = json.loads(body)
    except ValueError:
        data = {}
    if not isinstance(data, dict):
        data = {}
    mount = data.get("mount") if isinstance(data.get("mount"), dict) else {}
    pool = data.get("pool") if isinstance(data.get("pool"), dict) else {}
    cache = data.get("cache") if isinstance(data.get("cache"), dict) else {}
    mounted = mount.get("mounted") is True
    pool_state = pool.get("state")
    return {
        "reachable": True,
        "http_status": status,
        "status": data.get("status"),
        "mounted": mounted,
        "pool_state": pool_state,
        "pool_servers": pool.get("servers"),
        "cache_used_bytes": cache.get("used_bytes"),
        "cache_budget_bytes": cache.get("budget_bytes"),
        "gate_ok": data.get("status") == "ok" and mounted and pool_state == "configured",
    }


class ApiMonitor:
    """Reads /health and /metrics from the API. Failures become warnings, never exceptions."""

    def __init__(
        self, base_url: str, *, fetch: Fetch = http_fetch, timeout_s: float = FETCH_TIMEOUT_S
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._fetch = fetch
        self._timeout = timeout_s
        self.warnings: list[str] = []
        self.level = "none"

    def _warn(self, message: str) -> None:
        if message not in self.warnings:
            self.warnings.append(message)

    def health(self) -> dict[str, Any]:
        url = self.base_url + HEALTH_PATH
        try:
            status, body = self._fetch(url, self._timeout)
        except (OSError, ValueError, http.client.HTTPException) as exc:
            self._warn(f"api unreachable at {HEALTH_PATH}: {type(exc).__name__}")
            return {"reachable": False, "gate_ok": None}
        return summarise_health(status, body)

    def scrape(self) -> dict[str, float] | None:
        """One /metrics read: the parsed counters, or None (a warning is recorded)."""
        url = self.base_url + METRICS_PATH
        try:
            status, body = self._fetch(url, self._timeout)
        except (OSError, ValueError, http.client.HTTPException) as exc:
            self._warn(f"api unreachable at {METRICS_PATH}: {type(exc).__name__}")
            return None
        if status != 200:
            self._warn(f"{METRICS_PATH} answered HTTP {status}")
            return None
        values = parse_prometheus(body)
        self.level = metrics_level(values)
        return values


def summarise_metrics(
    before: dict[str, float] | None,
    after: dict[str, float] | None,
    timeline: list[dict[str, Any]],
    *,
    stream_bytes: int,
    level: str,
    warnings: list[str],
) -> dict[str, Any]:
    """Deltas of every _total counter, the cache hit ratio, amplification and warnings."""
    delta: dict[str, float] = {}
    if before is not None and after is not None:
        for name, value in after.items():
            if name.endswith("_total") and name in before:
                delta[name] = value - before[name]
    summary_warnings = list(warnings)
    hits = delta.get(CACHE_HITS)
    misses = delta.get(CACHE_MISSES)
    hit_ratio: float | None = None
    if hits is not None and misses is not None and hits + misses > 0:
        hit_ratio = hits / (hits + misses)
        if hit_ratio > HIT_RATIO_WARN:
            summary_warnings.append(
                f"cache hit ratio {hit_ratio:.1%} is over {HIT_RATIO_WARN:.0%}: "
                "the run may not have been cold"
            )
    fetched = delta.get(FETCH_BYTES)
    amplification = fetched / stream_bytes if fetched is not None and stream_bytes > 0 else None
    return {
        "level": level,
        "before": before,
        "after": after,
        "delta": delta,
        "timeline": timeline,
        "cache_hit_ratio": hit_ratio,
        "amplification": amplification,
        "warnings": summary_warnings,
    }
