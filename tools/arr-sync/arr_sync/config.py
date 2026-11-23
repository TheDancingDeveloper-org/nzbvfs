"""Environment-driven configuration.

Every value comes from the process environment. Secrets are held in fields
whose ``repr`` is suppressed, and validation errors name variables rather than
values.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from urllib.parse import urlsplit

from .errors import ConfigError

DEFAULT_TAG_DISK = "owner:disk"
DEFAULT_TAG_NZB = "owner:nzb"
DEFAULT_STATE_PATH = "arr-sync-state.sqlite"
DEFAULT_MAX_SWAPS_PER_DAY = 20
DEFAULT_PROBES_PER_DAY = 3
DEFAULT_FALLBACK_FAILURES = 2
DEFAULT_FALLBACK_NO_RELEASE_HOURS = 24

_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off"}


@dataclass(frozen=True)
class InstanceConfig:
    """One arr instance. The API key never appears in ``repr``."""

    name: str
    kind: str
    side: str
    base_url: str
    api_key: str = field(repr=False)


@dataclass(frozen=True)
class NzbvfsConfig:
    """The nzbvfs health endpoint. The API key never appears in ``repr``."""

    base_url: str
    api_key: str = field(repr=False)


@dataclass(frozen=True)
class Config:
    """Validated process configuration."""

    sonarr_disk: InstanceConfig
    sonarr_nzb: InstanceConfig
    dry_run: bool = True
    interval_seconds: float = 60.0
    tag_disk: str = DEFAULT_TAG_DISK
    tag_nzb: str = DEFAULT_TAG_NZB
    metrics_port: int = 0
    http_timeout_seconds: float = 30.0
    log_level: str = "INFO"
    enable_radarr: bool = False
    radarr_disk: InstanceConfig | None = None
    radarr_nzb: InstanceConfig | None = None
    swap_to_disk: bool = False
    swap_to_nzb: bool = False
    require_recycle_bin: bool = True
    probes_per_day: int = DEFAULT_PROBES_PER_DAY
    nzb_root_folder: str | None = None
    nzb_quality_profile_id: int | None = None
    state_path: str = DEFAULT_STATE_PATH
    max_swaps_per_day: int = DEFAULT_MAX_SWAPS_PER_DAY
    nzbvfs: NzbvfsConfig | None = None
    disk_root_folder: str | None = None
    disk_quality_profile_id: int | None = None
    # With apply on, sonarr-disk is written only when this is true (ARR_SYNC_ALLOW_DISK_WRITES).
    allow_disk_writes: bool = False
    # WI-4508: fail an episode back to sonarr-disk after this many failed grabs (0 = off) ...
    fallback_failures: int = DEFAULT_FALLBACK_FAILURES
    # ... or when no new release has been grabbed this many hours after a failure (0 = off).
    fallback_no_release_hours: int = DEFAULT_FALLBACK_NO_RELEASE_HOURS

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        enable_radarr: bool | None = None,
    ) -> Config:
        source = os.environ if env is None else env
        sonarr_disk = _instance(source, "SONARR_DISK", "sonarr-disk", "sonarr", "disk")
        sonarr_nzb = _instance(source, "SONARR_NZB", "sonarr-nzb", "sonarr", "nzb")

        radarr_enabled = (
            _bool(source, "ARR_SYNC_ENABLE_RADARR", False)
            if enable_radarr is None
            else enable_radarr
        )
        radarr_disk: InstanceConfig | None = None
        radarr_nzb: InstanceConfig | None = None
        if radarr_enabled:
            radarr_disk = _instance(source, "RADARR_DISK", "radarr-disk", "radarr", "disk")
            radarr_nzb = _instance(source, "RADARR_NZB", "radarr-nzb", "radarr", "nzb")

        tag_disk = _text(source, "ARR_SYNC_TAG_DISK", DEFAULT_TAG_DISK)
        tag_nzb = _text(source, "ARR_SYNC_TAG_NZB", DEFAULT_TAG_NZB)
        if tag_disk == tag_nzb:
            raise ConfigError("ARR_SYNC_TAG_DISK and ARR_SYNC_TAG_NZB must differ")

        swap_to_disk = _bool(source, "ARR_SYNC_SWAP_TO_DISK", False)
        swap_to_nzb = _bool(source, "ARR_SYNC_SWAP_TO_NZB", False)
        nzbvfs = _nzbvfs(source, required=swap_to_disk or swap_to_nzb)
        nzb_root_folder = _text(source, "ARR_SYNC_NZB_ROOT_FOLDER", "") or None
        if swap_to_nzb and nzb_root_folder is None:
            raise ConfigError(
                "ARR_SYNC_NZB_ROOT_FOLDER is required when ARR_SYNC_SWAP_TO_NZB is on"
            )

        return cls(
            sonarr_disk=sonarr_disk,
            sonarr_nzb=sonarr_nzb,
            dry_run=_bool(source, "ARR_SYNC_DRY_RUN", True),
            swap_to_disk=swap_to_disk,
            swap_to_nzb=swap_to_nzb,
            require_recycle_bin=_bool(source, "ARR_SYNC_REQUIRE_RECYCLE_BIN", True),
            probes_per_day=_non_negative_int(
                source, "ARR_SYNC_PROBES_PER_DAY", DEFAULT_PROBES_PER_DAY
            ),
            nzb_root_folder=nzb_root_folder,
            nzb_quality_profile_id=_optional_int(source, "ARR_SYNC_NZB_QUALITY_PROFILE_ID"),
            state_path=_text(source, "ARR_SYNC_STATE", DEFAULT_STATE_PATH),
            max_swaps_per_day=_non_negative_int(
                source, "ARR_SYNC_MAX_SWAPS_PER_DAY", DEFAULT_MAX_SWAPS_PER_DAY
            ),
            nzbvfs=nzbvfs,
            disk_root_folder=_text(source, "ARR_SYNC_DISK_ROOT_FOLDER", "") or None,
            disk_quality_profile_id=_optional_int(source, "ARR_SYNC_DISK_QUALITY_PROFILE_ID"),
            allow_disk_writes=_bool(source, "ARR_SYNC_ALLOW_DISK_WRITES", False),
            fallback_failures=_non_negative_int(
                source, "ARR_SYNC_FALLBACK_FAILURES", DEFAULT_FALLBACK_FAILURES
            ),
            fallback_no_release_hours=_non_negative_int(
                source, "ARR_SYNC_FALLBACK_NO_RELEASE_HOURS", DEFAULT_FALLBACK_NO_RELEASE_HOURS
            ),
            interval_seconds=_positive_float(source, "ARR_SYNC_INTERVAL_SECONDS", 60.0),
            tag_disk=tag_disk,
            tag_nzb=tag_nzb,
            metrics_port=_port(source, "ARR_SYNC_METRICS_PORT", 0),
            http_timeout_seconds=_positive_float(source, "ARR_SYNC_HTTP_TIMEOUT_SECONDS", 30.0),
            log_level=_log_level(source),
            enable_radarr=radarr_enabled,
            radarr_disk=radarr_disk,
            radarr_nzb=radarr_nzb,
        )


def _instance(
    env: Mapping[str, str], prefix: str, name: str, kind: str, side: str
) -> InstanceConfig:
    url_var = f"{prefix}_URL"
    key_var = f"{prefix}_API_KEY"
    raw_url = _required(env, url_var)
    api_key = _required(env, key_var)
    return InstanceConfig(
        name=name,
        kind=kind,
        side=side,
        base_url=_base_url(raw_url, url_var),
        api_key=api_key,
    )


def _nzbvfs(env: Mapping[str, str], *, required: bool) -> NzbvfsConfig | None:
    """The health endpoint is read only when swaps are on, so it is optional otherwise."""
    if not required and not env.get("NZBVFS_URL", "").strip():
        return None
    raw_url = _required(env, "NZBVFS_URL")
    api_key = _required(env, "NZBVFS_API_KEY")
    return NzbvfsConfig(base_url=_base_url(raw_url, "NZBVFS_URL"), api_key=api_key)


def _non_negative_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw, 10)
    except ValueError:
        raise ConfigError(f"{name} must be a whole number") from None
    if value < 0:
        raise ConfigError(f"{name} must not be negative")
    return value


def _optional_int(env: Mapping[str, str], name: str) -> int | None:
    raw = env.get(name, "").strip()
    if not raw:
        return None
    try:
        return int(raw, 10)
    except ValueError:
        raise ConfigError(f"{name} must be an integer") from None


def _required(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise ConfigError(f"{name} is required")
    return value


def _text(env: Mapping[str, str], name: str, default: str) -> str:
    value = env.get(name, "").strip()
    return value or default


def _base_url(raw: str, var: str) -> str:
    parts = urlsplit(raw)
    if parts.scheme not in {"http", "https"}:
        raise ConfigError(f"{var} must be an http:// or https:// URL")
    if not parts.hostname:
        raise ConfigError(f"{var} has no host")
    if parts.username or parts.password:
        raise ConfigError(f"{var} must not embed credentials")
    if parts.query or parts.fragment:
        raise ConfigError(f"{var} must not carry a query or fragment")
    path = parts.path.rstrip("/")
    return f"{parts.scheme}://{parts.netloc}{path}"


def _bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = env.get(name)
    if raw is None or not raw.strip():
        return default
    value = raw.strip().lower()
    if value in _TRUE:
        return True
    if value in _FALSE:
        return False
    raise ConfigError(f"{name} must be one of true/false, 1/0, yes/no, on/off")


def _positive_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        raise ConfigError(f"{name} must be a number") from None
    if value <= 0:
        raise ConfigError(f"{name} must be greater than zero")
    return value


def _port(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw, 10)
    except ValueError:
        raise ConfigError(f"{name} must be an integer port") from None
    if not 0 <= value <= 65535:
        raise ConfigError(f"{name} must be between 0 and 65535")
    return value


def _log_level(env: Mapping[str, str]) -> str:
    level = _text(env, "ARR_SYNC_LOG_LEVEL", "INFO").upper()
    allowed = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
    if level not in allowed:
        raise ConfigError("ARR_SYNC_LOG_LEVEL must be one of " + ", ".join(sorted(allowed)))
    return level
