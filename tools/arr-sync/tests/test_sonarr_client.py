from __future__ import annotations

import json

import pytest

from arr_sync.config import InstanceConfig
from arr_sync.errors import ApiError
from arr_sync.http import Response
from arr_sync.sonarr import RadarrClient, SonarrClient
from fakes import StubTransport, json_response


def instance(kind: str = "sonarr", name: str = "sonarr-disk") -> InstanceConfig:
    return InstanceConfig(
        name=name,
        kind=kind,
        side="disk",
        base_url=f"http://{name}.test:8989/{kind}",
        api_key="test-key",
    )


def test_list_series_uses_api_v3_under_the_base_path() -> None:
    transport = StubTransport(json_response(200, [{"id": 1}]))
    client = SonarrClient(instance(), transport=transport)
    assert client.list_series() == [{"id": 1}]
    method, url, headers, body = transport.calls[0]
    assert (method, url, body) == ("GET", "http://sonarr-disk.test:8989/sonarr/api/v3/series", None)
    assert headers["X-Api-Key"] == "test-key"
    assert headers["Accept"] == "application/json"


def test_create_tag_posts_a_label() -> None:
    transport = StubTransport(json_response(201, {"id": 3, "label": "owner:disk"}))
    client = SonarrClient(instance(), transport=transport)
    assert client.create_tag("owner:disk")["id"] == 3
    method, url, headers, body = transport.calls[0]
    assert (method, url) == ("POST", "http://sonarr-disk.test:8989/sonarr/api/v3/tag")
    assert headers["Content-Type"] == "application/json"
    assert json.loads(body or b"{}") == {"label": "owner:disk"}


def test_delete_series_never_deletes_files() -> None:
    transport = StubTransport(Response(200, b"", {}))
    client = SonarrClient(instance(), transport=transport)
    client.delete_series(91, delete_files=False)
    method, url, _, _ = transport.calls[0]
    assert method == "DELETE"
    assert url.endswith("/api/v3/series/91?deleteFiles=false")


def test_update_series_puts_the_full_resource() -> None:
    transport = StubTransport(json_response(200, {"id": 91}))
    client = SonarrClient(instance(), transport=transport)
    series = {"id": 91, "monitored": False, "tags": [2]}
    client.update_series(series)
    method, url, _, body = transport.calls[0]
    assert (method, url) == ("PUT", "http://sonarr-disk.test:8989/sonarr/api/v3/series/91")
    assert json.loads(body or b"{}") == series


def test_api_error_does_not_leak_the_key() -> None:
    transport = StubTransport(json_response(500, {"message": "boom"}))
    client = SonarrClient(instance(), transport=transport)
    with pytest.raises(ApiError) as raised:
        client.list_series()
    message = str(raised.value)
    assert "HTTP 500" in message
    assert "test-key" not in message
    assert raised.value.instance == "sonarr-disk"


def test_invalid_json_is_an_api_error() -> None:
    transport = StubTransport(Response(200, b"not json", {}))
    client = SonarrClient(instance(), transport=transport)
    with pytest.raises(ApiError, match="invalid JSON"):
        client.list_series()


def test_list_endpoints_reject_a_non_array_payload() -> None:
    transport = StubTransport(json_response(200, {"message": "unexpected"}))
    client = SonarrClient(instance(), transport=transport)
    with pytest.raises(ApiError, match="expected a JSON array"):
        client.list_series()


def test_radarr_movie_endpoints_are_path_compatible() -> None:
    transport = StubTransport(json_response(200, []))
    client = RadarrClient(instance("radarr", "radarr-disk"), transport=transport)
    assert client.list_movies() == []
    assert transport.calls[0][1] == "http://radarr-disk.test:8989/radarr/api/v3/movie"

    transport = StubTransport(Response(200, b"", {}))
    RadarrClient(instance("radarr", "radarr-disk"), transport=transport).delete_movie(7)
    assert transport.calls[0][1].endswith("/api/v3/movie/7?deleteFiles=false")
