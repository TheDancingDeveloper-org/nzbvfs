"""Read nzbvfs title health from ``GET /api/health/members``.

The endpoint is the nzbvfs auditor's publication (WI-4450). This client reads
it and nothing else. Parsing fails closed: a response without a boolean
``tripped`` or without a ``members`` list is an error, and an error means no
swap acts in that cycle.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from .config import NzbvfsConfig
from .errors import HealthError
from .http import Response, Transport, UrllibTransport

HEALTH_PATH = "/api/health/members"
STATE_UNPLAYABLE = "unplayable"
STATE_HEALTHY = "healthy"


@dataclass(frozen=True)
class Member:
    """One title as nzbvfs publishes it. ``path`` is the absolute mount path."""

    path: str
    state: str
    confirmed: bool
    checked_at: datetime | None
    reason: str = ""


@dataclass(frozen=True)
class HealthSnapshot:
    tripped: bool
    members: dict[str, Member]

    def confirmed_unplayable(self) -> list[Member]:
        return [
            member
            for member in sorted(self.members.values(), key=lambda item: item.path)
            if member.state == STATE_UNPLAYABLE and member.confirmed
        ]

    def get(self, path: str) -> Member | None:
        return self.members.get(path)


class NzbvfsHealthClient:
    def __init__(
        self,
        config: NzbvfsConfig,
        transport: Transport | None = None,
        timeout: float = 30.0,
    ) -> None:
        self._config = config
        self._transport: Transport = transport or UrllibTransport()
        self._timeout = timeout

    def snapshot(self) -> HealthSnapshot:
        url = f"{self._config.base_url}{HEALTH_PATH}"
        headers = {
            "Accept": "application/json",
            "X-Api-Key": self._config.api_key,
            "User-Agent": "nzbvfs-arr-sync/0.1",
        }
        response: Response = self._transport.request("GET", url, headers, None, self._timeout)
        if response.status >= 400:
            raise HealthError(f"nzbvfs: GET {HEALTH_PATH} returned HTTP {response.status}")
        try:
            payload = json.loads(response.body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            raise HealthError(f"nzbvfs: GET {HEALTH_PATH} returned invalid JSON") from None
        return parse_snapshot(payload)


def parse_snapshot(payload: Any) -> HealthSnapshot:
    if not isinstance(payload, dict):
        raise HealthError("nzbvfs health: expected a JSON object")
    tripped = payload.get("tripped")
    members = payload.get("members")
    if not isinstance(tripped, bool):
        raise HealthError("nzbvfs health: 'tripped' must be a boolean")
    if not isinstance(members, list):
        raise HealthError("nzbvfs health: 'members' must be a list")
    indexed: dict[str, Member] = {}
    for raw in members:
        member = _parse_member(raw)
        indexed[member.path] = member
    return HealthSnapshot(tripped=tripped, members=indexed)


def _parse_member(raw: Any) -> Member:
    if not isinstance(raw, dict):
        raise HealthError("nzbvfs health: each member must be an object")
    path = raw.get("path")
    state = raw.get("state")
    if not isinstance(path, str) or not path.startswith("/"):
        raise HealthError("nzbvfs health: member path must be an absolute path")
    if not isinstance(state, str):
        raise HealthError("nzbvfs health: member state must be a string")
    confirmed = raw.get("confirmed", False)
    if not isinstance(confirmed, bool):
        raise HealthError("nzbvfs health: member 'confirmed' must be a boolean")
    return Member(
        path=path,
        state=state,
        confirmed=confirmed,
        checked_at=_timestamp(raw.get("checked_at")),
        reason=str(raw.get("reason") or ""),
    )


def _timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None
