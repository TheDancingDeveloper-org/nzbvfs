from __future__ import annotations

import pytest

from arr_sync.config import NzbvfsConfig
from arr_sync.errors import HealthError
from arr_sync.health import NzbvfsHealthClient, parse_snapshot
from arr_sync.http import Response
from fakes import FakeHealth, RoutingTransport, StubTransport
from helpers import load_health_members

HEALTH_HOST = "nzbvfs.test"
HEALTH_KEY = "health-secret-key"


def _client(members: list[dict], *, tripped: bool = False) -> NzbvfsHealthClient:
    server = FakeHealth(HEALTH_HOST, HEALTH_KEY, members=members, tripped=tripped)
    transport = RoutingTransport([server])
    config = NzbvfsConfig(base_url=f"http://{HEALTH_HOST}:8080", api_key=HEALTH_KEY)
    return NzbvfsHealthClient(config, transport=transport, timeout=5)


SEVERANCE = "/mnt/nzbvfs/library/Severance/Season 01/Severance - S01E01.mkv"


def test_snapshot_reads_members_and_tripped_flag() -> None:
    snapshot = _client(load_health_members(), tripped=False).snapshot()
    assert snapshot.tripped is False
    assert snapshot.get(SEVERANCE) is not None
    unplayable = [member.path for member in snapshot.confirmed_unplayable()]
    assert unplayable == [SEVERANCE]


def test_unconfirmed_unplayable_is_not_acted_on() -> None:
    members = [
        {
            "path": "/tv/X/a.mkv",
            "state": "unplayable",
            "confirmed": False,
            "checked_at": "2026-11-20T10:00:00Z",
        }
    ]
    assert _client(members).snapshot().confirmed_unplayable() == []


def test_http_error_is_a_health_error_without_the_key() -> None:
    server = FakeHealth(HEALTH_HOST, HEALTH_KEY, fail_status=500)
    config = NzbvfsConfig(base_url=f"http://{HEALTH_HOST}:8080", api_key=HEALTH_KEY)
    client = NzbvfsHealthClient(config, transport=RoutingTransport([server]), timeout=5)
    with pytest.raises(HealthError, match="HTTP 500") as raised:
        client.snapshot()
    assert HEALTH_KEY not in str(raised.value)


def test_wrong_key_is_refused_without_leaking_it() -> None:
    server = FakeHealth(HEALTH_HOST, "the-real-key")
    config = NzbvfsConfig(base_url=f"http://{HEALTH_HOST}:8080", api_key="wrong-key")
    client = NzbvfsHealthClient(config, transport=RoutingTransport([server]), timeout=5)
    with pytest.raises(HealthError, match="HTTP 401") as raised:
        client.snapshot()
    assert "wrong-key" not in str(raised.value)


@pytest.mark.parametrize(
    "payload",
    [
        [],  # a bare list has no tripped flag: fail closed
        {"members": []},  # tripped missing
        {"tripped": "no", "members": []},  # tripped not a boolean
        {"tripped": False},  # members missing
        {"tripped": False, "members": [{"path": "relative.mkv", "state": "healthy"}]},
        {"tripped": False, "members": [{"path": "/a.mkv", "state": 3}]},
        {
            "tripped": False,
            "members": [{"path": "/a.mkv", "state": "unplayable", "confirmed": "yes"}],
        },
    ],
)
def test_malformed_snapshots_fail_closed(payload: object) -> None:
    with pytest.raises(HealthError):
        parse_snapshot(payload)


def test_invalid_json_is_a_health_error() -> None:
    stub = StubTransport(Response(200, b"not json", {}))
    config = NzbvfsConfig(base_url="http://nzbvfs.test:8080", api_key="k")
    with pytest.raises(HealthError, match="invalid JSON"):
        NzbvfsHealthClient(config, transport=stub, timeout=5).snapshot()


def test_published_release_name_is_read_and_optional() -> None:
    """WI-4486: nzbvfs publishes the release's SAB name; older payloads omit it."""
    season_pack = "/mnt/nzbvfs/tv/Show.S01.Pack/Season 1/ep1.mkv"
    members = [
        {
            "path": season_pack,
            "release": "Show.S01.Pack",
            "state": "unplayable",
            "confirmed": True,
            "checked_at": "2026-11-20T10:00:00Z",
        },
        {
            "path": "/mnt/nzbvfs/tv/Old/ep1.mkv",
            "state": "healthy",
            "confirmed": False,
            "checked_at": "2026-11-20T10:00:00Z",
        },
    ]
    snapshot = _client(members).snapshot()
    assert snapshot.get(season_pack).release == "Show.S01.Pack"
    assert snapshot.get("/mnt/nzbvfs/tv/Old/ep1.mkv").release is None
