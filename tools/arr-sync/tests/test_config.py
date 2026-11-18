from __future__ import annotations

import pytest

from arr_sync.config import Config
from arr_sync.errors import ConfigError


def test_defaults_are_dry_run_with_owner_tags(pair_env: dict[str, str]) -> None:
    config = Config.from_env(pair_env)
    assert config.dry_run is True
    assert config.interval_seconds == 60.0
    assert config.tag_disk == "owner:disk"
    assert config.tag_nzb == "owner:nzb"
    assert config.metrics_port == 0
    assert config.enable_radarr is False
    assert config.radarr_disk is None


def test_api_keys_never_appear_in_repr(pair_env: dict[str, str]) -> None:
    rendered = repr(Config.from_env(pair_env))
    assert "disk-key" not in rendered
    assert "nzb-key" not in rendered
    assert "owner:disk" in rendered


def test_missing_api_key_names_the_variable(pair_env: dict[str, str]) -> None:
    pair_env.pop("SONARR_NZB_API_KEY")
    with pytest.raises(ConfigError, match="SONARR_NZB_API_KEY"):
        Config.from_env(pair_env)


@pytest.mark.parametrize("raw", ["maybe", "2", ""])
def test_dry_run_bool_is_strict(pair_env: dict[str, str], raw: str) -> None:
    if not raw:
        pair_env["ARR_SYNC_DRY_RUN"] = raw
        assert Config.from_env(pair_env).dry_run is True
        return
    pair_env["ARR_SYNC_DRY_RUN"] = raw
    with pytest.raises(ConfigError, match="ARR_SYNC_DRY_RUN"):
        Config.from_env(pair_env)


@pytest.mark.parametrize("value", ["false", "0", "no", "off"])
def test_dry_run_can_be_turned_off(pair_env: dict[str, str], value: str) -> None:
    pair_env["ARR_SYNC_DRY_RUN"] = value
    assert Config.from_env(pair_env).dry_run is False


def test_url_must_not_embed_credentials(pair_env: dict[str, str]) -> None:
    pair_env["SONARR_DISK_URL"] = "http://user:pass@sonarr-disk.test:8989/sonarr"
    with pytest.raises(ConfigError, match="must not embed credentials"):
        Config.from_env(pair_env)


def test_url_must_be_http_and_keeps_base_path(pair_env: dict[str, str]) -> None:
    pair_env["SONARR_DISK_URL"] = "http://sonarr-disk.test:8989/sonarr/"
    assert Config.from_env(pair_env).sonarr_disk.base_url == ("http://sonarr-disk.test:8989/sonarr")
    pair_env["SONARR_DISK_URL"] = "ftp://sonarr-disk.test/sonarr"
    with pytest.raises(ConfigError, match="http"):
        Config.from_env(pair_env)


def test_owner_tags_must_differ(pair_env: dict[str, str]) -> None:
    pair_env["ARR_SYNC_TAG_DISK"] = "owner:same"
    pair_env["ARR_SYNC_TAG_NZB"] = "owner:same"
    with pytest.raises(ConfigError, match="must differ"):
        Config.from_env(pair_env)


def test_radarr_is_off_by_default_and_needs_its_variables(pair_env: dict[str, str]) -> None:
    with pytest.raises(ConfigError, match="RADARR_DISK_URL"):
        Config.from_env(pair_env, enable_radarr=True)

    pair_env.update(
        {
            "RADARR_DISK_URL": "http://radarr-disk.test:7878/radarr",
            "RADARR_DISK_API_KEY": "radarr-disk-key",
            "RADARR_NZB_URL": "http://radarr-nzb.test:7878/radarr",
            "RADARR_NZB_API_KEY": "radarr-nzb-key",
        }
    )
    config = Config.from_env(pair_env, enable_radarr=True)
    assert config.enable_radarr is True
    assert config.radarr_disk is not None
    assert config.radarr_nzb is not None
    assert "radarr-disk-key" not in repr(config)


def test_env_can_enable_radarr(pair_env: dict[str, str]) -> None:
    pair_env["ARR_SYNC_ENABLE_RADARR"] = "true"
    with pytest.raises(ConfigError, match="RADARR_DISK_URL"):
        Config.from_env(pair_env)


@pytest.mark.parametrize("raw", ["-1", "70000", "abc"])
def test_metrics_port_is_validated(pair_env: dict[str, str], raw: str) -> None:
    pair_env["ARR_SYNC_METRICS_PORT"] = raw
    with pytest.raises(ConfigError, match="ARR_SYNC_METRICS_PORT"):
        Config.from_env(pair_env)


def test_zero_metrics_port_disables_listener(pair_env: dict[str, str]) -> None:
    pair_env["ARR_SYNC_METRICS_PORT"] = "0"
    assert Config.from_env(pair_env).metrics_port == 0


def test_log_level_is_validated(pair_env: dict[str, str]) -> None:
    pair_env["ARR_SYNC_LOG_LEVEL"] = "verbose"
    with pytest.raises(ConfigError, match="ARR_SYNC_LOG_LEVEL"):
        Config.from_env(pair_env)
