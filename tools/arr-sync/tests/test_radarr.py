from __future__ import annotations

import logging

import pytest

from arr_sync.cli import main
from arr_sync.radarr import run_radarr_cycle


def test_radarr_cycle_is_stubbed_until_n12() -> None:
    with pytest.raises(NotImplementedError, match="N12"):
        run_radarr_cycle()


def test_enable_radarr_flag_refuses_to_start(
    monkeypatch: pytest.MonkeyPatch, pair_env: dict[str, str], caplog
) -> None:
    for name, value in pair_env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("RADARR_DISK_URL", "http://radarr-disk.test:7878/radarr")
    monkeypatch.setenv("RADARR_DISK_API_KEY", "radarr-disk-key")
    monkeypatch.setenv("RADARR_NZB_URL", "http://radarr-nzb.test:7878/radarr")
    monkeypatch.setenv("RADARR_NZB_API_KEY", "radarr-nzb-key")
    caplog.set_level(logging.ERROR)

    code = main(["--once", "--enable-radarr"])

    assert code == 2
    assert "N12" in caplog.text


def test_env_enabled_radarr_also_refuses(
    monkeypatch: pytest.MonkeyPatch, pair_env: dict[str, str], caplog
) -> None:
    for name, value in pair_env.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("ARR_SYNC_ENABLE_RADARR", "true")
    monkeypatch.setenv("RADARR_DISK_URL", "http://radarr-disk.test:7878/radarr")
    monkeypatch.setenv("RADARR_DISK_API_KEY", "radarr-disk-key")
    monkeypatch.setenv("RADARR_NZB_URL", "http://radarr-nzb.test:7878/radarr")
    monkeypatch.setenv("RADARR_NZB_API_KEY", "radarr-nzb-key")
    caplog.set_level(logging.ERROR)

    assert main(["--once"]) == 2
    assert "N12" in caplog.text
