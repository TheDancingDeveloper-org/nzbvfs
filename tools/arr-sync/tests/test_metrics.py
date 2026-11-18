from __future__ import annotations

from arr_sync.metrics import Metrics
from arr_sync.metrics_server import Status


def test_counters_render_prometheus_text() -> None:
    metrics = Metrics()
    metrics.increment("conflicts_total", pair="sonarr")
    metrics.increment("conflicts_total", pair="sonarr")
    metrics.increment("series_tagged_total", pair="sonarr", side="disk")
    rendered = metrics.render()
    assert "# TYPE arr_sync_conflicts_total counter" in rendered
    assert 'arr_sync_conflicts_total{pair="sonarr"} 2' in rendered
    assert 'arr_sync_series_tagged_total{pair="sonarr",side="disk"} 1' in rendered


def test_labels_are_escaped() -> None:
    metrics = Metrics()
    metrics.increment("cycles_total", note='a"b')
    assert 'note="a\\"b"' in metrics.render()


def test_get_returns_zero_for_unknown_counter() -> None:
    assert Metrics().get("conflicts_total", pair="sonarr") == 0


def test_status_tracks_failure_and_recovery() -> None:
    status = Status()
    assert status.snapshot()["last_cycle_ok"] is None
    status.record_failure("no route")
    failed = status.snapshot()
    assert failed["status"] == "error"
    assert failed["last_error"] == "no route"
    status.record_success()
    healthy = status.snapshot()
    assert healthy["status"] == "ok"
    assert healthy["last_error"] is None
