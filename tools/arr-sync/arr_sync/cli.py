"""Command-line entry point and cycle runner."""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import threading
from collections.abc import Callable, Sequence
from dataclasses import replace

from . import __version__
from .config import Config
from .errors import ArrSyncError, ConfigError
from .health import NzbvfsHealthClient
from .http import Transport, UrllibTransport
from .metrics import Metrics
from .metrics_server import MetricsServer, Status
from .ownership import PairSyncer
from .probe import ProbeCycle, ProbeResult
from .radarr import run_radarr_cycle
from .sonarr import GatedSonarrClient, SonarrClient
from .state import SwapStore
from .swap import SwapCycle, SwapResult

LOGGER = logging.getLogger("arr_sync")

TransportFactory = Callable[[], Transport]
Sleep = Callable[[float], bool]


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        config = Config.from_env(enable_radarr=True if args.enable_radarr else None)
    except ConfigError as error:
        print(f"arr-sync: {error}", file=sys.stderr)
        return 2
    config = _apply_args(config, args)
    _setup_logging(config.log_level)
    return run(config, once=args.once)


def _apply_args(config: Config, args: argparse.Namespace) -> Config:
    if args.apply:
        config = replace(config, dry_run=False)
    if args.dry_run:
        config = replace(config, dry_run=True)
    if args.interval_seconds is not None:
        config = replace(config, interval_seconds=args.interval_seconds)
    if args.metrics_port is not None:
        config = replace(config, metrics_port=args.metrics_port)
    return config


def run(
    config: Config,
    *,
    once: bool = False,
    transport_factory: TransportFactory = UrllibTransport,
    stop: threading.Event | None = None,
    sleep: Sleep | None = None,
) -> int:
    """Run cycles. Tests pass ``once=True`` and a fixture transport."""
    metrics = Metrics()
    status = Status()
    server: MetricsServer | None = None
    store: SwapStore | None = None
    if config.enable_radarr:
        try:
            run_radarr_cycle()
        except NotImplementedError as error:
            LOGGER.error("%s", error)
            return 2

    if config.metrics_port:
        server = MetricsServer(config.metrics_port, metrics, status)
        server.start()
        LOGGER.info("metrics listening on :%s", server.port)

    try:
        swapper: SwapCycle | None = None
        prober: ProbeCycle | None = None
        if config.swap_to_disk or config.swap_to_nzb:
            # Off by default. Swaps are read in dry-run and written only with --apply.
            store = SwapStore(config.state_path, writable=not config.dry_run)
        if config.swap_to_disk and store is not None:
            swapper = _build_swap_cycle(config, transport_factory, metrics, store)
        if config.swap_to_nzb and store is not None:
            prober = _build_probe_cycle(config, transport_factory, metrics, store)
        if not config.dry_run and not config.allow_disk_writes:
            LOGGER.warning(
                "ARR_SYNC_ALLOW_DISK_WRITES=false: sonarr-disk writes are skipped; nzb side only"
            )
        syncer = PairSyncer(
            _disk_client(config, transport_factory, metrics),
            SonarrClient(
                config.sonarr_nzb,
                transport=transport_factory(),
                timeout=config.http_timeout_seconds,
            ),
            metrics,
            tag_disk=config.tag_disk,
            tag_nzb=config.tag_nzb,
            apply=not config.dry_run,
            logger=LOGGER,
        )
        stop_event = (stop or threading.Event()) if once else (stop or _install_stop_handlers())
        wait = sleep or stop_event.wait

        while True:
            metrics.increment("cycles_total", pair="sonarr")
            if store is not None:
                # Open probes stay monitored on both sides; the planner must not resolve them.
                syncer.probes = store.probe_ids()
            try:
                result = syncer.run_cycle()
                if swapper is not None:
                    _log_swaps(swapper.run_cycle())
                if prober is not None:
                    _log_probes(prober.run_cycle())
            except ArrSyncError as error:
                metrics.increment("cycle_errors_total", pair="sonarr")
                status.record_failure(str(error))
                LOGGER.error("cycle failed: %s", error)
                if once:
                    return 1
            else:
                status.record_success()
                LOGGER.info(
                    "cycle complete shared=%s actions=%s tagged=%s episodes_resolved=%s dry_run=%s",
                    result.shared,
                    result.actions,
                    result.tagged,
                    result.episodes_resolved,
                    config.dry_run,
                )
                if once:
                    return 0
            if wait(config.interval_seconds):
                LOGGER.info("stop requested")
                return 0
    finally:
        if store is not None:
            store.close()
        if server is not None:
            server.stop()


def _disk_client(
    config: Config, transport_factory: TransportFactory, metrics: Metrics
) -> GatedSonarrClient:
    """The only way a cycle reaches sonarr-disk, so the write gate cannot be bypassed."""
    return GatedSonarrClient(
        config.sonarr_disk,
        allow_writes=config.allow_disk_writes,
        metrics=metrics,
        logger=LOGGER,
        transport=transport_factory(),
        timeout=config.http_timeout_seconds,
    )


def _build_swap_cycle(
    config: Config,
    transport_factory: TransportFactory,
    metrics: Metrics,
    store: SwapStore,
) -> SwapCycle:
    if config.nzbvfs is None:
        raise ConfigError("NZBVFS_URL and NZBVFS_API_KEY are required when swaps are on")
    timeout = config.http_timeout_seconds
    return SwapCycle(
        disk=_disk_client(config, transport_factory, metrics),
        nzb=SonarrClient(config.sonarr_nzb, transport=transport_factory(), timeout=timeout),
        health=NzbvfsHealthClient(config.nzbvfs, transport=transport_factory(), timeout=timeout),
        store=store,
        metrics=metrics,
        apply=not config.dry_run,
        max_swaps_per_day=config.max_swaps_per_day,
        disk_root_folder=config.disk_root_folder,
        disk_quality_profile_id=config.disk_quality_profile_id,
        allow_disk_writes=config.allow_disk_writes,
        fallback_failures=config.fallback_failures,
        fallback_no_release_hours=config.fallback_no_release_hours,
        logger=LOGGER,
    )


def _build_probe_cycle(
    config: Config,
    transport_factory: TransportFactory,
    metrics: Metrics,
    store: SwapStore,
) -> ProbeCycle:
    if config.nzbvfs is None:
        raise ConfigError("NZBVFS_URL and NZBVFS_API_KEY are required when swaps are on")
    timeout = config.http_timeout_seconds
    return ProbeCycle(
        disk=_disk_client(config, transport_factory, metrics),
        nzb=SonarrClient(config.sonarr_nzb, transport=transport_factory(), timeout=timeout),
        health=NzbvfsHealthClient(config.nzbvfs, transport=transport_factory(), timeout=timeout),
        store=store,
        metrics=metrics,
        apply=not config.dry_run,
        max_swaps_per_day=config.max_swaps_per_day,
        probes_per_day=config.probes_per_day,
        nzb_root_folder=config.nzb_root_folder,
        nzb_quality_profile_id=config.nzb_quality_profile_id,
        require_recycle_bin=config.require_recycle_bin,
        logger=LOGGER,
    )


def _log_probes(result: ProbeResult) -> None:
    LOGGER.info(
        "probe cycle started=%s completed=%s dropped=%s refused=%s tripped=%s",
        result.started,
        result.completed,
        result.dropped,
        result.refused,
        result.tripped,
    )


def _log_swaps(result: SwapResult) -> None:
    LOGGER.info(
        "swap cycle started=%s completed=%s healed=%s tripped=%s",
        result.started,
        result.completed,
        result.healed,
        result.tripped,
    )


def _install_stop_handlers() -> threading.Event:
    stop = threading.Event()

    def request_stop(_signum: int, _frame: object) -> None:
        stop.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    return stop


def _setup_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="arr-sync",
        description="Per-episode ownership between the nzbvfs Sonarr instances.",
    )
    parser.add_argument("--version", action="version", version=__version__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--apply",
        action="store_true",
        help="write changes (default is dry-run)",
    )
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="explicitly keep dry-run on (the default)",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="run one cycle and exit; a failure exits non-zero",
    )
    parser.add_argument(
        "--interval-seconds",
        type=_positive_float,
        default=None,
        help="seconds between cycles (overrides ARR_SYNC_INTERVAL_SECONDS)",
    )
    parser.add_argument(
        "--metrics-port",
        type=_port,
        default=None,
        help="serve /metrics and /health on this port (0 disables)",
    )
    parser.add_argument(
        "--enable-radarr",
        action="store_true",
        help="build the Radarr pair; ownership is stubbed until N12",
    )
    return parser.parse_args(argv)


def _positive_float(raw: str) -> float:
    value = float(raw)
    if value <= 0:
        raise argparse.ArgumentTypeError("must be greater than zero")
    return value


def _port(raw: str) -> int:
    value = int(raw, 10)
    if not 0 <= value <= 65535:
        raise argparse.ArgumentTypeError("must be between 0 and 65535")
    return value


if __name__ == "__main__":
    sys.exit(main())
