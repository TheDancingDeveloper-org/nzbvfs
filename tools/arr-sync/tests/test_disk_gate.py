"""ARR_SYNC_ALLOW_DISK_WRITES: with apply on and the flag off, sonarr-disk gets no writes."""

from __future__ import annotations

import logging
from dataclasses import replace
from typing import Any
from urllib.parse import urlsplit

import pytest

from arr_sync.cli import run
from arr_sync.config import Config
from arr_sync.http import Response
from arr_sync.metrics import Metrics
from arr_sync.sonarr import GatedSonarrClient
from fakes import Call

DISK_HOST = "sonarr-disk.test"
NZB_HOST = "sonarr-nzb.test"
SKIP_LOG = "skipped disk write (ARR_SYNC_ALLOW_DISK_WRITES=false)"


class Recorder:
    """A transport that records every request and answers 200 with an empty object."""

    def __init__(self) -> None:
        self.calls: list[Call] = []

    def request(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes | None,
        timeout: float,
    ) -> Response:
        del headers, timeout
        parts = urlsplit(url)
        self.calls.append(
            Call(method, parts.hostname or "", parts.path, {}, body=body and body.decode())
        )
        # GETs answer an array (what the list endpoints expect); writes answer an object.
        return Response(200, b"[]" if method == "GET" else b"{}", {})

    @property
    def writes(self) -> list[Call]:
        return [call for call in self.calls if call.method != "GET"]


def _disk_writes(transport: Any) -> list[Call]:
    return [call for call in transport.writes if call.host == DISK_HOST]


def _gated(recorder: Recorder, *, allow: bool, metrics: Metrics | None = None) -> GatedSonarrClient:
    config = Config.from_env(
        {
            "SONARR_DISK_URL": f"http://{DISK_HOST}:8989/sonarr",
            "SONARR_DISK_API_KEY": "disk-key",
            "SONARR_NZB_URL": f"http://{NZB_HOST}:8989/sonarr",
            "SONARR_NZB_API_KEY": "nzb-key",
        }
    )
    return GatedSonarrClient(
        config.sonarr_disk,
        allow_writes=allow,
        metrics=metrics or Metrics(),
        logger=logging.getLogger("arr_sync.test"),
        transport=recorder,
    )


def test_flag_defaults_to_off(config: Config) -> None:
    assert config.allow_disk_writes is False


def test_flag_is_read_from_the_environment(pair_env: dict[str, str]) -> None:
    env = dict(pair_env, ARR_SYNC_ALLOW_DISK_WRITES="true")
    assert Config.from_env(env).allow_disk_writes is True


def test_apply_without_flag_makes_no_disk_writes(config: Config, make_pair, caplog) -> None:
    caplog.set_level(logging.INFO)
    _, _, transport = make_pair()
    code = run(
        replace(config, dry_run=False, allow_disk_writes=False),
        once=True,
        transport_factory=lambda: transport,
    )
    assert code == 0
    assert _disk_writes(transport) == []
    assert SKIP_LOG in caplog.text
    # The nzb side is still written, as before.
    assert any(call.host == NZB_HOST for call in transport.writes)


def test_apply_with_flag_writes_the_disk_side(config: Config, make_pair, caplog) -> None:
    caplog.set_level(logging.INFO)
    _, _, transport = make_pair()
    code = run(
        replace(config, dry_run=False, allow_disk_writes=True),
        once=True,
        transport_factory=lambda: transport,
    )
    assert code == 0
    assert _disk_writes(transport)
    assert SKIP_LOG not in caplog.text


def test_dry_run_writes_nothing_with_or_without_flag(config: Config, make_pair) -> None:
    for flag in (False, True):
        _, _, transport = make_pair()
        run(
            replace(config, dry_run=True, allow_disk_writes=flag),
            once=True,
            transport_factory=lambda shared=transport: shared,
        )
        assert transport.writes == []


WRITE_CALLS: list[tuple[str, Any]] = [
    ("create_tag", lambda c: c.create_tag("owner:disk")),
    ("update_series", lambda c: c.update_series({"id": 7, "tags": [1]})),
    ("delete_series", lambda c: c.delete_series(7, delete_files=True)),
    ("add_series", lambda c: c.add_series({"tvdbId": 9, "title": "x"})),
    (
        "set_episode_monitored",
        lambda c: c.set_episode_monitored({"id": 5, "monitored": False}, True),
    ),
    ("delete_episode_file", lambda c: c.delete_episode_file(3)),
    ("search_episodes", lambda c: c.search_episodes([4])),
    ("mark_grab_failed", lambda c: c.mark_grab_failed(8)),
]


@pytest.mark.parametrize(("name", "call"), WRITE_CALLS, ids=[name for name, _ in WRITE_CALLS])
def test_every_write_method_is_skipped_without_the_flag(name: str, call: Any) -> None:
    recorder = Recorder()
    metrics = Metrics()
    client = _gated(recorder, allow=False, metrics=metrics)
    reply = call(client)
    assert recorder.writes == [], name
    assert isinstance(reply, (dict, type(None))), name
    if isinstance(reply, dict):
        assert "id" in reply, name
    skipped = metrics.get(
        "disk_writes_skipped_total",
        pair="sonarr",
        method=_method(name),
        resource=_resource(name),
    )
    assert skipped == 1


def test_skipped_create_tag_returns_an_id_so_the_cycle_carries_on() -> None:
    client = _gated(Recorder(), allow=False)
    assert client.create_tag("owner:disk")["id"] == 0


def test_reads_still_go_through_without_the_flag() -> None:
    recorder = Recorder()
    client = _gated(recorder, allow=False)
    client.list_series()
    client.list_episodes(1)
    assert [call.method for call in recorder.calls] == ["GET", "GET"]


def test_writes_pass_through_with_the_flag() -> None:
    recorder = Recorder()
    client = _gated(recorder, allow=True)
    client.create_tag("owner:disk")
    assert [call.method for call in recorder.writes] == ["POST"]


def test_gate_refuses_a_non_disk_instance(config: Config) -> None:
    with pytest.raises(ValueError):
        GatedSonarrClient(config.sonarr_nzb, allow_writes=False, metrics=Metrics())


def _method(name: str) -> str:
    return {
        "create_tag": "POST",
        "update_series": "PUT",
        "delete_series": "DELETE",
        "add_series": "POST",
        "set_episode_monitored": "PUT",
        "delete_episode_file": "DELETE",
        "search_episodes": "POST",
        "mark_grab_failed": "POST",
    }[name]


def _resource(name: str) -> str:
    return {
        "create_tag": "tag",
        "update_series": "series",
        "delete_series": "series",
        "add_series": "series",
        "set_episode_monitored": "episode",
        "delete_episode_file": "episodefile",
        "search_episodes": "command",
        "mark_grab_failed": "history",
    }[name]
