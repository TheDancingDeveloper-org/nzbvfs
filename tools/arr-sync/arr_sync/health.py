"""Read nzbvfs title health from ``GET /api/health/members``.

The endpoint is the nzbvfs auditor's publication (WI-4450). This client reads
it and nothing else. Parsing fails closed: a response without a boolean
``tripped`` or without a ``members`` list is an error, and an error means no
swap acts in that cycle.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from .config import NzbvfsConfig
from .errors import HealthError
from .http import Response, Transport, UrllibTransport

HEALTH_PATH = "/api/health/members"
STATE_UNPLAYABLE = "unplayable"
STATE_HEALTHY = "healthy"
STATE_DEGRADED = "degraded"
STATE_UNRECOVERABLE = "unrecoverable"
# Probe gates (WI-4453): three clean full audits spanning at least 21 days.
PROBE_MIN_CLEAN_FULL_AUDITS = 3
PROBE_MIN_CLEAN_SPAN_SECONDS = 21 * 86400


@dataclass(frozen=True)
class Member:
    """One title as nzbvfs publishes it. ``path`` is the absolute mount path."""

    path: str
    state: str
    confirmed: bool
    checked_at: datetime | None
    reason: str = ""
    full_checked_at: datetime | None = None
    clean_full_audits: int = 0
    first_clean_at: datetime | None = None
    # The release's SAB name as nzbvfs stores it (WI-4486). None from an older
    # nzbvfs, which publishes no such field.
    release: str | None = None
    # The auditor marks a degraded title as beyond repair (WI-4507).
    beyond_repair: bool = False

    def unrecoverable(self) -> bool:
        """The auditor gave up on this title: state unrecoverable, or degraded beyond repair."""
        return self.state == STATE_UNRECOVERABLE or (
            self.state == STATE_DEGRADED and self.beyond_repair
        )

    def clean_for_probe(self) -> bool:
        """Healthy on enough full audits that span the probe window (WI-4453 gate 2)."""
        if self.state != STATE_HEALTHY or self.clean_full_audits < PROBE_MIN_CLEAN_FULL_AUDITS:
            return False
        if self.first_clean_at is None or self.full_checked_at is None:
            return False
        span = (self.full_checked_at - self.first_clean_at).total_seconds()
        return span >= PROBE_MIN_CLEAN_SPAN_SECONDS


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

    def unrecoverable_members(self) -> list[Member]:
        return [
            member
            for member in sorted(self.members.values(), key=lambda item: item.path)
            if member.unrecoverable()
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
    clean_full_audits = raw.get("clean_full_audits", 0)
    if not isinstance(clean_full_audits, int) or isinstance(clean_full_audits, bool):
        raise HealthError("nzbvfs health: member 'clean_full_audits' must be an integer")
    return Member(
        path=path,
        state=state,
        confirmed=confirmed,
        checked_at=_timestamp(raw.get("checked_at")),
        reason=str(raw.get("reason") or ""),
        full_checked_at=_timestamp(raw.get("full_checked_at")),
        clean_full_audits=clean_full_audits,
        first_clean_at=_timestamp(raw.get("first_clean_at")),
        release=_release(raw.get("release")),
        beyond_repair=raw.get("beyond_repair") is True,
    )


def _release(value: Any) -> str | None:
    return str(value) if isinstance(value, str) and value else None


def _timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)
