from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from arr_sync.config import Config
from fakes import FakeArr, RoutingTransport
from helpers import load


@pytest.fixture
def pair_env() -> dict[str, str]:
    return {
        "SONARR_DISK_URL": "http://sonarr-disk.test:8989/sonarr",
        "SONARR_DISK_API_KEY": "disk-key",
        "SONARR_NZB_URL": "http://sonarr-nzb.test:8989/sonarr",
        "SONARR_NZB_API_KEY": "nzb-key",
    }


@pytest.fixture
def config(pair_env: dict[str, str]) -> Config:
    return Config.from_env(pair_env)


MakePair = Callable[..., tuple[FakeArr, FakeArr, RoutingTransport]]


@pytest.fixture
def make_pair() -> MakePair:
    def build(
        *,
        series_disk: list[dict[str, Any]] | None = None,
        series_nzb: list[dict[str, Any]] | None = None,
        tags_disk: list[dict[str, Any]] | None = None,
        tags_nzb: list[dict[str, Any]] | None = None,
        episodes_disk: list[dict[str, Any]] | None = None,
        episodes_nzb: list[dict[str, Any]] | None = None,
    ) -> tuple[FakeArr, FakeArr, RoutingTransport]:
        disk = FakeArr(
            "sonarr-disk.test",
            "disk-key",
            series_disk if series_disk is not None else load("series_disk.json"),
            tags_disk if tags_disk is not None else load("tags_disk.json"),
            episodes=episodes_disk if episodes_disk is not None else load("episodes_disk.json"),
            episode_files=load("episodefiles_disk.json"),
        )
        nzb = FakeArr(
            "sonarr-nzb.test",
            "nzb-key",
            series_nzb if series_nzb is not None else load("series_nzb.json"),
            tags_nzb if tags_nzb is not None else load("tags_nzb.json"),
            episodes=episodes_nzb if episodes_nzb is not None else load("episodes_nzb.json"),
        )
        return disk, nzb, RoutingTransport([disk, nzb])

    return build
