"""Errors that are safe to print: they never carry a credential."""


class ArrSyncError(Exception):
    """Base class for configuration and runtime failures."""


class ConfigError(ArrSyncError):
    """The environment does not describe a usable configuration."""


class TransportError(ArrSyncError):
    """The HTTP request could not be completed."""


class ApiError(ArrSyncError):
    """An arr instance answered with a non-success status."""

    def __init__(self, instance: str, method: str, path: str, status: int, body: str) -> None:
        self.instance = instance
        self.method = method
        self.path = path
        self.status = status
        self.body = body
        detail = " ".join(body.split())[:500]
        super().__init__(f"{instance}: {method} {path} returned HTTP {status}: {detail}")


class HealthError(ArrSyncError):
    """nzbvfs did not return a usable health snapshot. Nothing acts on it."""


class SwapError(ArrSyncError):
    """A swap step found the Sonarr state it cannot continue from."""
