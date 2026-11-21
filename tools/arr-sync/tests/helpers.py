from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

from arr_sync.config import Config
from arr_sync.metrics import Metrics
from arr_sync.ownership import PairSyncer
from arr_sync.sonarr import SonarrClient
from fakes import RoutingTransport

FIXTURES = Path(__file__).parent / "fixtures" / "sonarr_v4"
HEALTH_FIXTURES = Path(__file__).parent / "fixtures" / "nzbvfs"


def load(name: str) -> list[dict[str, Any]]:
    return json.loads((FIXTURES / name).read_text())


def load_health_members() -> list[dict[str, Any]]:
    """The ``members`` of the hand-written health fixture (design §3.3)."""
    payload = json.loads((HEALTH_FIXTURES / "health_members.json").read_text())
    return list(payload["members"])


def build_syncer(
    config: Config,
    transport: RoutingTransport,
    *,
    apply: bool,
    metrics: Metrics | None = None,
    logger: logging.Logger | None = None,
    probes: frozenset[int] = frozenset(),
) -> PairSyncer:
    return PairSyncer(
        SonarrClient(config.sonarr_disk, transport=transport, timeout=5),
        SonarrClient(config.sonarr_nzb, transport=transport, timeout=5),
        metrics=metrics or Metrics(),
        tag_disk=config.tag_disk,
        tag_nzb=config.tag_nzb,
        apply=apply,
        probes=probes,
        logger=logger,
    )
