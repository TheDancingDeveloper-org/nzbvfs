"""Sonarr v4 API client (the v4 server still exposes API v3 paths)."""

from __future__ import annotations

import json
from typing import Any
from urllib.parse import urlencode

from .config import InstanceConfig
from .errors import ApiError
from .http import Response, Transport, UrllibTransport

API_PATH = "/api/v3"


class SonarrClient:
    """Minimal client for the series, tag and series-mutation endpoints."""

    def __init__(
        self,
        instance: InstanceConfig,
        transport: Transport | None = None,
        timeout: float = 30.0,
    ) -> None:
        self.instance = instance
        self._transport: Transport = transport or UrllibTransport()
        self._timeout = timeout

    def list_series(self) -> list[dict[str, Any]]:
        payload = self._request("GET", "/series")
        if not isinstance(payload, list):
            raise ApiError(self.instance.name, "GET", "/series", 200, "expected a JSON array")
        return list(payload)

    def list_tags(self) -> list[dict[str, Any]]:
        payload = self._request("GET", "/tag")
        if not isinstance(payload, list):
            raise ApiError(self.instance.name, "GET", "/tag", 200, "expected a JSON array")
        return list(payload)

    def create_tag(self, label: str) -> dict[str, Any]:
        payload = self._request("POST", "/tag", body={"label": label})
        return dict(payload)

    def update_series(self, series: dict[str, Any]) -> dict[str, Any]:
        series_id = series["id"]
        payload = self._request("PUT", f"/series/{series_id}", body=series)
        return dict(payload)

    def delete_series(self, series_id: int, *, delete_files: bool = False) -> None:
        query = urlencode({"deleteFiles": "true" if delete_files else "false"})
        self._request("DELETE", f"/series/{series_id}", query=query)

    def _request(
        self,
        method: str,
        path: str,
        *,
        query: str = "",
        body: dict[str, Any] | None = None,
    ) -> Any:
        url = f"{self.instance.base_url}{API_PATH}{path}"
        if query:
            url = f"{url}?{query}"
        headers = {
            "Accept": "application/json",
            "X-Api-Key": self.instance.api_key,
            "User-Agent": "nzbvfs-arr-sync/0.1",
        }
        encoded: bytes | None = None
        if body is not None:
            encoded = json.dumps(body, separators=(",", ":")).encode()
            headers["Content-Type"] = "application/json"
        response: Response = self._transport.request(method, url, headers, encoded, self._timeout)
        if response.status >= 400:
            raise ApiError(
                self.instance.name,
                method,
                path,
                response.status,
                response.body.decode("utf-8", "replace"),
            )
        if response.status == 204 or not response.body:
            return None
        try:
            return json.loads(response.body)
        except json.JSONDecodeError as error:
            raise ApiError(
                self.instance.name,
                method,
                path,
                response.status,
                f"invalid JSON: {error.msg}",
            ) from None


class RadarrClient(SonarrClient):
    """Radarr API v3 client stub for N12.

    The movie endpoints are the same shape as Sonarr's series endpoints; the
    ownership cycle that uses them is not implemented until N12.
    """

    def list_movies(self) -> list[dict[str, Any]]:
        payload = self._request("GET", "/movie")
        return list(payload)

    def update_movie(self, movie: dict[str, Any]) -> dict[str, Any]:
        movie_id = movie["id"]
        payload = self._request("PUT", f"/movie/{movie_id}", body=movie)
        return dict(payload)

    def delete_movie(self, movie_id: int, *, delete_files: bool = False) -> None:
        query = urlencode({"deleteFiles": "true" if delete_files else "false"})
        self._request("DELETE", f"/movie/{movie_id}", query=query)
