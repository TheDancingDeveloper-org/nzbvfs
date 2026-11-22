"""Sonarr v4 API client (the v4 server still exposes API v3 paths)."""

from __future__ import annotations

import json
import logging
from typing import Any
from urllib.parse import urlencode

from .config import InstanceConfig
from .errors import ApiError
from .http import Response, Transport, UrllibTransport
from .metrics import Metrics

LOGGER = logging.getLogger("arr_sync")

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

    def add_series(self, series: dict[str, Any]) -> dict[str, Any]:
        """Add a series from a lookup result, unmonitored and with no search.

        The caller monitors the one episode it needs. ``addOptions`` is sent
        because Sonarr v4 rejects an add without it.
        """
        body = dict(series)
        body["monitored"] = False
        body["addOptions"] = {
            "monitor": "none",
            "searchForMissingEpisodes": False,
            "searchForCutoffUnmetEpisodes": False,
        }
        payload = self._request("POST", "/series", body=body)
        return dict(payload)

    def list_episodes(self, series_id: int) -> list[dict[str, Any]]:
        return self._list_for_series("/episode", series_id)

    def list_episode_files(self, series_id: int) -> list[dict[str, Any]]:
        return self._list_for_series("/episodefile", series_id)

    def set_episode_monitored(self, episode: dict[str, Any], monitored: bool) -> dict[str, Any]:
        """PUT the whole episode resource with ``monitored`` changed."""
        episode_id = episode["id"]
        body = dict(episode)
        body["monitored"] = monitored
        payload = self._request("PUT", f"/episode/{episode_id}", body=body)
        return dict(payload)

    def delete_episode_file(self, file_id: int) -> None:
        self._request("DELETE", f"/episodefile/{file_id}")

    def search_episodes(self, episode_ids: list[int]) -> dict[str, Any]:
        """Queue an EpisodeSearch command for the given episode ids."""
        payload = self._request(
            "POST",
            "/command",
            body={"name": "EpisodeSearch", "episodeIds": [int(item) for item in episode_ids]},
        )
        return dict(payload)

    def mark_grab_failed(self, history_id: int) -> None:
        """Mark a grab failed: Sonarr blocklists the release and re-searches."""
        self._request("POST", f"/history/failed/{history_id}")

    def lookup_series(self, term: str) -> list[dict[str, Any]]:
        """Search the metadata source, as the Add Series screen does."""
        return self._get_list("/series/lookup", query=urlencode({"term": term}))

    def list_root_folders(self) -> list[dict[str, Any]]:
        return self._get_list("/rootfolder")

    def list_quality_profiles(self) -> list[dict[str, Any]]:
        return self._get_list("/qualityprofile")

    def recycle_bin_configured(self) -> bool:
        """True when media management names a recycle bin, so a delete is recoverable."""
        payload = self._request("GET", "/config/mediamanagement")
        if not isinstance(payload, dict):
            raise ApiError(
                self.instance.name, "GET", "/config/mediamanagement", 200, "expected object"
            )
        return bool(str(payload.get("recycleBin") or "").strip())

    def list_episode_history(self, episode_id: int) -> list[dict[str, Any]]:
        """Newest-first history records for one episode, grabs and failures alike."""
        query = urlencode(
            {
                "episodeId": episode_id,
                "pageSize": 250,
                "sortKey": "date",
                "sortDirection": "descending",
            }
        )
        payload = self._request("GET", "/history", query=query)
        records = payload.get("records") if isinstance(payload, dict) else payload
        if not isinstance(records, list):
            raise ApiError(self.instance.name, "GET", "/history", 200, "expected records")
        return [dict(item) for item in records]

    def _get_list(self, path: str, *, query: str = "") -> list[dict[str, Any]]:
        payload = self._request("GET", path, query=query)
        if not isinstance(payload, list):
            raise ApiError(self.instance.name, "GET", path, 200, "expected a JSON array")
        return list(payload)

    def _list_for_series(self, path: str, series_id: int) -> list[dict[str, Any]]:
        query = urlencode({"seriesId": series_id})
        payload = self._request("GET", path, query=query)
        if not isinstance(payload, list):
            raise ApiError(self.instance.name, "GET", path, 200, "expected a JSON array")
        return list(payload)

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


class GatedSonarrClient(SonarrClient):
    """The sonarr-disk client. Every disk write passes through one gate.

    With ``allow_writes`` false, any non-GET request is skipped in
    ``_request``, the single point every mutation goes through. Each skip is
    logged and counted, and returns a reply shaped like the real one (``id``
    0 where a caller reads one), so the cycle carries on without a write.
    """

    def __init__(
        self,
        instance: InstanceConfig,
        *,
        allow_writes: bool,
        metrics: Metrics,
        logger: logging.Logger = LOGGER,
        transport: Transport | None = None,
        timeout: float = 30.0,
    ) -> None:
        if instance.side != "disk":
            raise ValueError("GatedSonarrClient guards the disk instance only")
        super().__init__(instance, transport=transport, timeout=timeout)
        self.allow_writes = allow_writes
        self._metrics = metrics
        self._logger = logger

    def _request(
        self,
        method: str,
        path: str,
        *,
        query: str = "",
        body: dict[str, Any] | None = None,
    ) -> Any:
        if self.allow_writes or method == "GET":
            return super()._request(method, path, query=query, body=body)
        resource = path.strip("/").split("/", 1)[0] or "root"
        self._metrics.increment(
            "disk_writes_skipped_total", pair="sonarr", method=method, resource=resource
        )
        self._logger.info(
            "skipped disk write (ARR_SYNC_ALLOW_DISK_WRITES=false): %s %s", method, path
        )
        reply: dict[str, Any] = dict(body) if body else {}
        reply.setdefault("id", 0)
        return reply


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
