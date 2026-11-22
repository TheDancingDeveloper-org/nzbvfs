from __future__ import annotations

import logging
from dataclasses import replace

import pytest

from arr_sync.cli import _apply_args, _parse_args, main, run
from arr_sync.config import Config


def test_run_once_dry_run_returns_zero_and_writes_nothing(
    config: Config, make_pair, caplog
) -> None:
    caplog.set_level(logging.INFO)
    _, _, transport = make_pair()
    code = run(config, once=True, transport_factory=lambda: transport)
    assert code == 0
    assert transport.writes == []
    assert "dry_run=True" in caplog.text


def test_run_once_apply_writes(config: Config, make_pair) -> None:
    _, _, transport = make_pair()
    code = run(
        replace(config, dry_run=False, allow_disk_writes=True),
        once=True,
        transport_factory=lambda: transport,
    )
    assert code == 0
    assert transport.writes


def test_run_once_failure_returns_one_without_leaking_the_key(
    config: Config, make_pair, caplog
) -> None:
    disk, _, transport = make_pair()
    disk.fail_status = 500
    code = run(config, once=True, transport_factory=lambda: transport)
    assert code == 1
    assert "disk-key" not in caplog.text
    assert "HTTP 500" in caplog.text


def test_apply_flag_turns_dry_run_off(config: Config) -> None:
    args = _parse_args(["--apply"])
    assert _apply_args(config, args).dry_run is False
    args = _parse_args(["--dry-run"])
    assert _apply_args(replace(config, dry_run=False), args).dry_run is True
    assert _apply_args(config, _parse_args([])).dry_run is True


def test_cli_overrides_interval_and_metrics_port(config: Config) -> None:
    args = _parse_args(["--interval-seconds", "5", "--metrics-port", "9090"])
    updated = _apply_args(config, args)
    assert updated.interval_seconds == 5
    assert updated.metrics_port == 9090


def test_main_missing_config_returns_two(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    for name in ("SONARR_DISK_URL", "SONARR_DISK_API_KEY", "SONARR_NZB_URL", "SONARR_NZB_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    code = main(["--once"])
    assert code == 2
    assert "SONARR_DISK_URL" in capsys.readouterr().err


def test_version_exits_zero() -> None:
    with pytest.raises(SystemExit) as raised:
        main(["--version"])
    assert raised.value.code == 0
