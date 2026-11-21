"""Radarr ownership: endpoints stubbed, cycle lands in N12."""

from __future__ import annotations

from typing import NoReturn


def run_radarr_cycle(*_args: object, **_kwargs: object) -> NoReturn:
    """Refuse until N12 implements per-movie ownership."""
    raise NotImplementedError(
        "Radarr ownership is not implemented in N8; N12 wires the stubbed "
        "/api/v3/movie endpoints into the same per-title ownership rule"
    )
