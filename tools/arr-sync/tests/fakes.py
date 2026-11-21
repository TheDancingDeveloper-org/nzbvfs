"""A stateful fake of the Sonarr v4 endpoints arr-sync uses.

The fake is fed the recorded fixtures and answers real HTTP-shaped requests
from the production client, so the tests exercise URL building, headers,
bodies and mutation order without a network or a running service.
"""

from __future__ import annotations

import copy
import json
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qs, urlsplit

from arr_sync.http import Response

# After every grab the tests use (their clock starts in 2027), so a failure always follows it.
FAILED_AT = "2030-01-01T00:00:00Z"


@dataclass
class Call:
    method: str
    host: str
    path: str
    query: dict[str, list[str]]
    body: Any = None
    api_key: str = ""


@dataclass
class FakeArr:
    host: str
    api_key: str
    series: list[dict[str, Any]] = field(default_factory=list)
    tags: list[dict[str, Any]] = field(default_factory=list)
    fail_status: int | None = None
    episodes: list[dict[str, Any]] = field(default_factory=list)
    episode_files: list[dict[str, Any]] = field(default_factory=list)
    media_management: dict[str, Any] = field(default_factory=lambda: {"recycleBin": ""})
    lookup: list[dict[str, Any]] = field(default_factory=list)
    root_folders: list[dict[str, Any]] = field(default_factory=list)
    quality_profiles: list[dict[str, Any]] = field(default_factory=list)
    history: list[dict[str, Any]] = field(default_factory=list)
    # Episodes that appear when a series is added, keyed by its tvdbId.
    episodes_on_add: dict[int, list[dict[str, Any]]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.series = copy.deepcopy(self.series)
        self.tags = copy.deepcopy(self.tags)
        self.episodes = copy.deepcopy(self.episodes)
        self.episode_files = copy.deepcopy(self.episode_files)
        self.lookup = copy.deepcopy(self.lookup)
        self.root_folders = copy.deepcopy(self.root_folders)
        self.quality_profiles = copy.deepcopy(self.quality_profiles)
        self.history = copy.deepcopy(self.history)

    def next_tag_id(self) -> int:
        return max((int(tag["id"]) for tag in self.tags), default=0) + 1

    def next_series_id(self) -> int:
        return max((int(item["id"]) for item in self.series), default=0) + 1

    def next_id(self, items: list[dict[str, Any]]) -> int:
        return max((int(item["id"]) for item in items), default=0) + 1


@dataclass
class FakeHealth:
    """nzbvfs ``/api/health/members``. Answers the same way the real endpoint would."""

    host: str
    api_key: str
    members: list[dict[str, Any]] = field(default_factory=list)
    tripped: bool = True
    fail_status: int | None = None

    def respond(self, method: str, path: str, api_key: str) -> Response:
        if api_key != self.api_key:
            return _json(401, {"message": "unauthorized"})
        if self.fail_status is not None:
            return _json(self.fail_status, {"message": "fixture failure"})
        if method == "GET" and path == "/api/health/members":
            return _json(200, {"tripped": self.tripped, "members": copy.deepcopy(self.members)})
        return _json(404, {"message": f"no fixture route for {method} {path}"})


class RoutingTransport:
    """Routes by hostname and keeps server state across requests."""

    def __init__(self, servers: list[FakeArr]) -> None:
        self.servers = {server.host: server for server in servers}
        self.calls: list[Call] = []

    @property
    def writes(self) -> list[Call]:
        return [call for call in self.calls if call.method != "GET"]

    def request(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes | None,
        timeout: float,
    ) -> Response:
        del timeout
        parts = urlsplit(url)
        host = parts.hostname or ""
        server = self.servers[host]
        api_key = headers.get("X-Api-Key", "")
        query = parse_qs(parts.query)
        decoded = json.loads(body) if body else None
        self.calls.append(
            Call(
                method=method,
                host=host,
                path=parts.path,
                query=query,
                body=decoded,
                api_key=api_key,
            )
        )
        if isinstance(server, FakeHealth):
            return server.respond(method, parts.path, api_key)
        if api_key != server.api_key:
            return _json(401, {"message": "unauthorized"})
        if server.fail_status is not None:
            return _json(server.fail_status, {"message": "fixture failure"})

        relative = parts.path.split("/api/v3", 1)[-1]
        segments = [segment for segment in relative.split("/") if segment]
        if method == "GET" and segments == ["series"]:
            return _json(200, server.series)
        if method == "GET" and segments == ["tag"]:
            return _json(200, server.tags)
        if method == "POST" and segments == ["tag"]:
            tag = {"id": server.next_tag_id(), "label": decoded["label"]}
            server.tags.append(tag)
            return _json(201, tag)
        if method == "PUT" and len(segments) == 2 and segments[0] == "series":
            return _replace(server.series, int(segments[1]), decoded)
        if method == "DELETE" and len(segments) == 2 and segments[0] == "series":
            server.series = [item for item in server.series if int(item["id"]) != int(segments[1])]
            return Response(200, b"", {})
        if method == "POST" and segments == ["series"]:
            added = dict(decoded, id=server.next_series_id())
            server.series.append(added)
            for template in server.episodes_on_add.get(int(decoded.get("tvdbId", 0)), []):
                server.episodes.append(
                    dict(
                        template,
                        id=server.next_id(server.episodes),
                        seriesId=added["id"],
                        hasFile=False,
                        episodeFileId=0,
                    )
                )
            return _json(201, added)
        if method == "GET" and segments == ["series", "lookup"]:
            return _json(200, server.lookup)
        if method == "GET" and segments == ["config", "mediamanagement"]:
            return _json(200, server.media_management)
        if method == "GET" and segments == ["rootfolder"]:
            return _json(200, server.root_folders)
        if method == "GET" and segments == ["qualityprofile"]:
            return _json(200, server.quality_profiles)
        if method == "GET" and segments == ["history"]:
            wanted = query.get("episodeId")
            records = [
                item for item in server.history if not wanted or str(item["episodeId"]) == wanted[0]
            ]
            return _json(200, {"page": 1, "pageSize": 250, "records": records})
        if method == "GET" and segments == ["episode"]:
            return _json(200, _for_series(server.episodes, query))
        if method == "GET" and segments == ["episodefile"]:
            return _json(200, _for_series(server.episode_files, query))
        if method == "PUT" and len(segments) == 2 and segments[0] == "episode":
            return _replace(server.episodes, int(segments[1]), decoded)
        if method == "DELETE" and len(segments) == 2 and segments[0] == "episodefile":
            file_id = int(segments[1])
            if not any(int(item["id"]) == file_id for item in server.episode_files):
                return _json(404, {"message": f"episode file {file_id} not found"})
            server.episode_files = [
                item for item in server.episode_files if int(item["id"]) != file_id
            ]
            # Sonarr unlinks the file from its episode, so the episode no longer has one.
            for episode in server.episodes:
                if int(episode.get("episodeFileId") or 0) == file_id:
                    episode["episodeFileId"] = 0
                    episode["hasFile"] = False
            return Response(200, b"", {})
        if method == "POST" and segments == ["command"]:
            return _json(201, {"id": 1, "name": decoded["name"], "body": decoded})
        if method == "POST" and len(segments) == 3 and segments[:2] == ["history", "failed"]:
            grab_id = int(segments[2])
            grab = next((item for item in server.history if int(item["id"]) == grab_id), None)
            if grab is None:
                return _json(404, {"message": f"history {grab_id} not found"})
            # Sonarr records the failure as a new event, after the grab, and re-searches.
            server.history.append(
                {
                    "id": server.next_id(server.history),
                    "episodeId": grab["episodeId"],
                    "eventType": "downloadFailed",
                    "date": FAILED_AT,
                }
            )
            return Response(200, b"", {})
        return _json(404, {"message": f"no fixture route for {method} {parts.path}"})


class StubTransport:
    """One fixed response, with every request recorded."""

    def __init__(self, response: Response) -> None:
        self.response = response
        self.calls: list[tuple[str, str, dict[str, str], bytes | None]] = []

    def request(
        self,
        method: str,
        url: str,
        headers: dict[str, str],
        body: bytes | None,
        timeout: float,
    ) -> Response:
        del timeout
        self.calls.append((method, url, dict(headers), body))
        return self.response


def json_response(status: int, payload: Any) -> Response:
    return _json(status, payload)


def _json(status: int, payload: Any) -> Response:
    return Response(status, json.dumps(payload).encode(), {"Content-Type": "application/json"})


def _for_series(items: list[dict[str, Any]], query: dict[str, list[str]]) -> list[dict[str, Any]]:
    wanted = query.get("seriesId")
    if not wanted:
        return copy.deepcopy(items)
    return [copy.deepcopy(item) for item in items if str(item["seriesId"]) == wanted[0]]


def _replace(series: list[dict[str, Any]], series_id: int, replacement: dict[str, Any]) -> Response:
    for index, item in enumerate(series):
        if int(item["id"]) == series_id:
            series[index] = copy.deepcopy(replacement)
            return _json(200, replacement)
    return _json(404, {"message": f"series {series_id} not found"})
