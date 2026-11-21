"""B2 at the command line: the /health gate (exit 2), an unreachable API (a warning), plan
output, a busy ledger, and an --out under the mount that writes nothing into the mount."""

from __future__ import annotations

import json
import socket
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from nzbvfs_bench.cli import main
from nzbvfs_bench.discover import MIN_RELEASE_BYTES
from nzbvfs_bench.ledger import ledger_lock

BIG = MIN_RELEASE_BYTES + 1


def sparse(path: Path, size: int) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as handle:
        handle.truncate(size)
    return str(path)


class _Degraded(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        body = json.dumps(
            {
                "status": "degraded",
                "pool": {"state": "configured", "servers": 1},
                "mount": {"path": "/mnt/nzbvfs", "mounted": False},
            }
        ).encode()
        self.send_response(503)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args: object) -> None:
        pass


@pytest.fixture
def degraded_api() -> Iterator[str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Degraded)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()


def closed_port_url() -> str:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    return f"http://127.0.0.1:{port}"  # nothing listens here any more


def test_a_degraded_health_answer_refuses_the_run_with_exit_two(
    tmp_path: Path, degraded_api: str
) -> None:
    media = sparse(tmp_path / "films" / "Film.mkv", BIG)
    out = tmp_path / "out"
    code = main(
        [
            "run",
            "--files",
            media,
            "--bitrate-source",
            "flag",
            "--api",
            degraded_api,
            "--out",
            str(out),
            "--mount",
            str(tmp_path / "mnt"),
        ]
    )
    assert code == 2
    assert not (out / "ledger.json").exists()  # refused before any range was reserved
    assert not (out / "runs").exists()  # and no report was started


def test_an_unreachable_api_is_a_warning_and_the_run_passes(tmp_path: Path) -> None:
    media = sparse(tmp_path / "films" / "Film.mkv", BIG)
    out = tmp_path / "out"
    code = main(
        [
            "run",
            "--files",
            media,
            "--bitrate-source",
            "flag",
            "--bitrate-mbps",
            "8",
            "--duration",
            "1",
            "--startup",
            "0.1s",
            "--buffer-ahead",
            "1s",
            "--resume",
            "0.1s",
            "--stagger",
            "0s",
            "--api",
            closed_port_url(),
            "--out",
            str(out),
            "--mount",
            str(tmp_path / "mnt"),
        ]
    )
    assert code == 0
    (report_path,) = (out / "runs").glob("*/report.json")
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["health"]["before"]["reachable"] is False
    assert report["health"]["warnings"]
    assert report["metrics"]["metrics_level"] == "none"
    assert report["metrics"]["amplification"] is None
    assert report["metrics"]["warnings"]


def test_plan_prints_offsets_room_and_the_gb_estimate_and_writes_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    media = sparse(tmp_path / "films" / "Film.mkv", 2 * BIG)
    out = tmp_path / "out"
    code = main(
        [
            "plan",
            "--files",
            media,
            "--bitrate-source",
            "flag",
            "--duration",
            "300",
            "--bitrate-mbps",
            "20",
            "--out",
            str(out),
            "--mount",
            str(tmp_path / "mnt"),
        ]
    )
    assert code == 0
    printed = capsys.readouterr().out
    assert "start_offset" in printed
    assert "room_left_GB" in printed
    assert "estimate:" in printed and "GB reserved" in printed
    assert not (out / "ledger.json").exists()


def test_a_busy_ledger_refuses_the_run_with_exit_two(tmp_path: Path) -> None:
    media = sparse(tmp_path / "films" / "Film.mkv", BIG)
    out = tmp_path / "out"
    with ledger_lock(out / "ledger.lock"):
        code = main(
            [
                "run",
                "--files",
                media,
                "--bitrate-source",
                "flag",
                "--api",
                "",
                "--out",
                str(out),
                "--mount",
                str(tmp_path / "mnt"),
            ]
        )
    assert code == 2
    assert not (out / "ledger.json").exists()


def test_an_out_under_the_mount_writes_no_lock_into_the_mount(tmp_path: Path) -> None:
    mount = tmp_path / "mnt"
    mount.mkdir()
    media = sparse(tmp_path / "films" / "Film.mkv", BIG)
    code = main(
        [
            "run",
            "--files",
            media,
            "--bitrate-source",
            "flag",
            "--api",
            "",
            "--mount",
            str(mount),
            "--out",
            str(mount / "x"),
        ]
    )
    assert code == 2
    assert list(mount.iterdir()) == []


def test_list_prints_the_catalogue(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    mount = tmp_path / "mnt"
    sparse(mount / "library" / "Show.S01E01" / "Show.S01E01.mkv", BIG)
    code = main(["list", "--mount", str(mount), "--out", str(tmp_path / "out")])
    assert code == 0
    assert "Show.S01E01" in capsys.readouterr().out
