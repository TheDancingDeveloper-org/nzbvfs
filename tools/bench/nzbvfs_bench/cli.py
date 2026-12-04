"""Command line for ``nzbvfs-bench`` (design section 3.1).

Commands:
  run   pick the releases, reserve their cold ranges, play the streams, write the report
  plan  print what a run would read (bitrate, offset, room left, GB estimate); writes nothing
  list  print the release catalogue (walking the mount only when it is not cached)
  ledger  show, back up, prune or reset the cold-offset ledger (see docs/bench.md)

Exit codes: 0 pass, 1 an underrun or a failed stream, 2 configuration error (a bad value, an
unreadable file, a /health refusal, too few releases, a busy ledger), 3 aborted (deadline,
SIGTERM or SIGINT, or the mount was lost).
"""

from __future__ import annotations

import argparse
import os
import random
import re
import signal
import sys
import threading
import uuid
from collections.abc import Sequence
from contextlib import ExitStack
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from nzbvfs_bench import __version__
from nzbvfs_bench.discover import (
    BITRATE_AUTO,
    BITRATE_MODES,
    MIN_RELEASE_BYTES,
    DiscoveryError,
    Probe,
    load_catalogue,
    parse_roots,
    probe_ffprobe,
    resolve_bitrate,
    seeded_order,
)
from nzbvfs_bench.ledger import Ledger, backup_ledger, ledger_lock, window_bytes
from nzbvfs_bench.metrics import DEFAULT_API, ApiMonitor
from nzbvfs_bench.player import SEEK_KINDS, PlayConfig
from nzbvfs_bench.reader import FileReader, Reader
from nzbvfs_bench.report import delimited_block, summary_table, write_report
from nzbvfs_bench.runner import EXIT_CONFIG, Runner, RunSpec
from nzbvfs_bench.safety import check_chunk, check_out_dir, harness_deadline_s
from nzbvfs_bench.sequential import (
    PACED,
    PATTERNS,
    SEEK_READ_BYTES,
    SEQUENTIAL_UNPACED,
    check_block,
    run_sequential,
)

ENV_PREFIX = "NZBVFS_BENCH_"
MEGABIT = 10**6
DEFAULT_STREAMS = 12
CATALOGUE_NAME = "catalogue.json"
LEDGER_NAME = "ledger.json"
LOCK_NAME = "ledger.lock"
_QUANTITY = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*([A-Za-z]*)\s*$")
_SIZE_UNITS = {
    "": 1,
    "b": 1,
    "kib": 1024,
    "mib": 1024**2,
    "gib": 1024**3,
    "kb": 1000,
    "mb": 10**6,
    "gb": 10**9,
}
_TIME_UNITS = {"": 1.0, "s": 1.0, "m": 60.0}


class ConfigError(ValueError):
    """A bad command-line value or setup (exit code 2)."""


@dataclass(frozen=True)
class Pick:
    """One stream: its file, bitrate, the reserved cold range, and the room left after it."""

    path: str
    size: int
    bitrate_bps: float
    bitrate_source: str
    start_offset: int
    window: int
    room_left: int
    # True when the window was cut to the file's 2-98 % span: the stream stays inside it (§3.4).
    window_cut: bool = False


@dataclass
class Prepared:
    picks: list[Pick]
    play: PlayConfig
    config: dict[str, Any]
    environment: dict[str, Any]
    discovery: dict[str, Any] | None
    run_id: str
    out_dir: Path
    stagger_s: float
    metrics_interval_s: float
    health_before: dict[str, Any] | None = None
    monitor: ApiMonitor | None = None
    readers: list[Reader] = field(default_factory=list)
    ledger: Ledger | None = None

    def spec(self) -> RunSpec:
        return RunSpec(
            readers=self.readers,
            paths=[pick.path for pick in self.picks],
            play=self.play,
            out_dir=self.out_dir,
            budget_s=harness_deadline_s(self.play.duration_s),
            stagger_s=self.stagger_s,
            config=self.config,
            environment=self.environment,
            run_id=self.run_id,
            bitrates_bps=[pick.bitrate_bps for pick in self.picks],
            bitrate_sources=[pick.bitrate_source for pick in self.picks],
            windows=[(pick.start_offset, pick.start_offset + pick.window) for pick in self.picks],
            window_cuts=[pick.window_cut for pick in self.picks],
            ledger=self.ledger,
            discovery=self.discovery,
            health_before=self.health_before,
            monitor=self.monitor,
            metrics_interval_s=self.metrics_interval_s,
        )


def parse_size(text: str) -> int:
    """'1MiB', '512KiB', '4096' -> bytes."""
    match = _QUANTITY.match(text)
    unit = match.group(2).lower() if match else None
    if match is None or unit not in _SIZE_UNITS:
        raise ConfigError(f"not a size: {text!r} (use e.g. 1MiB, 512KiB or 4096)")
    return int(float(match.group(1)) * _SIZE_UNITS[unit])


def parse_seconds(text: str) -> float:
    """'30s', '2.5', '1m' -> seconds."""
    match = _QUANTITY.match(text)
    unit = match.group(2).lower() if match else None
    if match is None or unit not in _TIME_UNITS:
        raise ConfigError(f"not a duration: {text!r} (use e.g. 30s, 2.5s or 1m)")
    return float(match.group(1)) * _TIME_UNITS[unit]


def _env(name: str, default: str) -> str:
    return os.environ.get(ENV_PREFIX + name, default)


# ----- arguments ----------------------------------------------------------------


def _add_selection(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--files",
        nargs="+",
        metavar="PATH",
        help="play these files, one stream each (skips discovery)",
    )
    parser.add_argument(
        "--streams",
        type=int,
        default=int(_env("STREAMS", str(DEFAULT_STREAMS))),
        help="releases to pick by discovery (default 12)",
    )
    parser.add_argument("--mount", default=_env("MOUNT", "/mnt/nzbvfs"), help="the FUSE mount")
    parser.add_argument("--seed", type=int, default=int(_env("SEED", "0")))
    parser.add_argument(
        "--roots",
        default=_env("ROOTS", ""),
        help="comma-separated directories under --mount to walk (default: library,complete; "
        "else Movies,TV)",
    )
    parser.add_argument(
        "--refresh", action="store_true", help="walk the mount again instead of catalogue.json"
    )
    parser.add_argument(
        "--out", default=_env("OUT", "nzbvfs-bench-out"), help="output directory, not under --mount"
    )


def _add_bitrate(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bitrate-mbps",
        type=float,
        default=float(_env("BITRATE_MBPS", "20")),
        help="fixed content bitrate per stream, in Mbit/s (used when ffprobe cannot say)",
    )
    parser.add_argument(
        "--bitrate-scale",
        type=float,
        default=float(_env("BITRATE_SCALE", "1.0")),
        help="multiplier on the bitrate, to measure headroom",
    )
    parser.add_argument(
        "--bitrate-source",
        choices=BITRATE_MODES,
        default=_env("BITRATE_SOURCE", BITRATE_AUTO),
        help="auto: ffprobe, else the flag; flag: never probe",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=float(_env("DURATION", "300")),
        help="seconds each stream plays",
    )


def _add_play(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--chunk", default=_env("CHUNK", "1MiB"), help="read size, at most 16MiB")
    parser.add_argument(
        "--buffer-ahead", default=_env("BUFFER_AHEAD", "30s"), help="buffer kept ahead of play"
    )
    parser.add_argument("--startup", default=_env("STARTUP", "4s"), help="startup burst")
    parser.add_argument(
        "--resume", default=_env("RESUME", "2s"), help="buffer to resume after a stall"
    )
    parser.add_argument("--seek", choices=SEEK_KINDS, default=_env("SEEK", "none"))
    parser.add_argument("--stagger", default=_env("STAGGER", "1s"), help="delay between starts")
    parser.add_argument(
        "--api",
        default=_env("API", DEFAULT_API),
        help='the nzbvfs API for /health and /metrics; "" turns the scrape off',
    )
    parser.add_argument(
        "--metrics-interval",
        default=_env("METRICS_INTERVAL", "10s"),
        help="how often /metrics is scraped during a run",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="nzbvfs-bench", description="Simulated-player playback benchmark for nzbvfs."
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)

    run = commands.add_parser("run", help="play the streams and write a report")
    _add_selection(run)
    _add_bitrate(run)
    _add_play(run)
    run.add_argument(
        "--pattern",
        choices=PATTERNS,
        default=_env("PATTERN", PACED),
        help="paced (default: the simulated player) or sequential-unpaced (one file, read back "
        "to back in --chunk blocks, then --seeks timed seeks; WI-4485)",
    )
    run.add_argument(
        "--span",
        default=_env("SPAN", "8MiB"),
        help="sequential-unpaced: bytes to read back to back",
    )
    run.add_argument(
        "--offset",
        default=_env("OFFSET", ""),
        help="sequential-unpaced: where the read starts (default: a seeded, block-aligned offset)",
    )
    run.add_argument(
        "--seeks",
        type=int,
        default=int(_env("SEEKS", "20")),
        help="sequential-unpaced: random seeks timed after the pass (default 20)",
    )

    plan = commands.add_parser("plan", help="show what a run would read; writes nothing")
    _add_selection(plan)
    _add_bitrate(plan)
    _add_play(plan)

    catalogue = commands.add_parser("list", help="print the release catalogue")
    catalogue.add_argument("--mount", default=_env("MOUNT", "/mnt/nzbvfs"))
    catalogue.add_argument("--out", default=_env("OUT", "nzbvfs-bench-out"))
    catalogue.add_argument("--refresh", action="store_true")
    catalogue.add_argument(
        "--roots",
        default=_env("ROOTS", ""),
        help="comma-separated directories under --mount to walk (default: library,complete; "
        "else Movies,TV)",
    )

    ledger = commands.add_parser(
        "ledger", help="show, back up, prune or reset the cold-offset ledger (WI-4446)"
    )
    ledger_actions = ledger.add_subparsers(dest="ledger_action", required=True)
    for action, help_text in (
        ("show", "print what the ledger holds; writes nothing"),
        ("backup", "copy ledger.json aside as ledger.json.bak-<UTC stamp>"),
        ("prune", "drop files that are no longer on disk (backs up first)"),
        ("reset", "back up, then forget reserved and read ranges (all, or --file)"),
    ):
        action_parser = ledger_actions.add_parser(action, help=help_text)
        action_parser.add_argument("--out", default=_env("OUT", "nzbvfs-bench-out"))
        if action == "reset":
            action_parser.add_argument(
                "--file",
                action="append",
                dest="files",
                metavar="PATH",
                help="forget only this file's ranges (repeatable); default: every file",
            )
    return parser


# ----- preparing a run ----------------------------------------------------------


def _check_positive(args: argparse.Namespace) -> None:
    if args.bitrate_mbps <= 0:
        raise ConfigError("--bitrate-mbps must be positive")
    if args.bitrate_scale <= 0:
        raise ConfigError("--bitrate-scale must be positive")
    if args.duration <= 0:
        raise ConfigError("--duration must be positive")
    if args.streams < 1:
        raise ConfigError("--streams must be at least 1")


def _explicit_sizes(paths: Sequence[str]) -> list[tuple[str, int]]:
    sized = []
    for path in paths:
        if not Path(path).is_file():
            raise ConfigError(f"{path} is not a regular file")
        size = Path(path).stat().st_size
        if size <= 0:
            raise ConfigError(f"{path} is empty")
        sized.append((path, size))
    return sized


def prepare(args: argparse.Namespace, *, commit: bool, probe: Probe = probe_ffprobe) -> Prepared:
    """Choose the releases and reserve their cold ranges. Nothing is saved unless `commit`.

    `commit` is the run: it checks /health (when the scrape is on), opens the files, and saves
    the ledger before the caller reads anything. A plan passes commit=False and leaves no trace.
    Raises ConfigError, DiscoveryError, SafetyError or LedgerError, all ValueErrors (exit 2).
    """
    _check_positive(args)
    chunk = parse_size(args.chunk)
    check_chunk(chunk)
    buffer_ahead = parse_seconds(args.buffer_ahead)
    startup = parse_seconds(args.startup)
    resume = parse_seconds(args.resume)
    stagger = parse_seconds(args.stagger)
    metrics_interval = parse_seconds(args.metrics_interval)
    if stagger < 0:
        raise ConfigError("--stagger must not be negative")
    if metrics_interval <= 0:
        raise ConfigError("--metrics-interval must be positive")
    flag_bps = args.bitrate_mbps * MEGABIT / 8
    base_bps = flag_bps * args.bitrate_scale
    play = PlayConfig(
        bitrate_bps=base_bps,
        duration_s=args.duration,
        chunk_bytes=chunk,
        buffer_ahead_s=buffer_ahead,
        startup_s=startup,
        resume_s=resume,
        seek=args.seek,
        seed=args.seed,
    )
    mount = Path(args.mount)
    out_dir = Path(args.out)
    check_out_dir(out_dir, mount)
    run_id = uuid.uuid4().hex[:12]

    monitor: ApiMonitor | None = None
    health_before: dict[str, Any] | None = None
    if commit and args.api:
        monitor = ApiMonitor(args.api)
        health_before = monitor.health()
        if health_before["reachable"] and not health_before["gate_ok"]:
            raise ConfigError(
                "/health refused the run: "
                f"status={health_before['status']!r} mounted={health_before['mounted']} "
                f"pool={health_before['pool_state']!r} (needs ok, mounted, configured)"
            )

    discovery: dict[str, Any] | None
    streams = len(args.files) if args.files else args.streams
    if args.files:
        ordered = _explicit_sizes(args.files)
        discovery = {"source": "files", "selected": None}
        cache_status = None
    else:
        catalogue = load_catalogue(
            out_dir / CATALOGUE_NAME, mount, refresh=args.refresh, roots=parse_roots(args.roots)
        )
        if len(catalogue.candidates) < streams:
            raise DiscoveryError(
                f"found {len(catalogue.candidates)} releases under {mount}; "
                f"{streams} are needed (catalogue {catalogue.cache_path})"
            )
        ordered = [
            (candidate.path, candidate.size)
            for candidate in seeded_order(catalogue.candidates, args.seed)
        ]
        cache_status = catalogue.status
        discovery = {
            "source": "catalogue",
            "catalogue": str(catalogue.cache_path),
            "cache": catalogue.status,
            "scanned_at": catalogue.scanned_at,
            "candidates": len(catalogue.candidates),
            "min_bytes": MIN_RELEASE_BYTES,
            "seed": args.seed,
            "streams_requested": streams,
            "selected": None,
        }

    ledger = Ledger.load(out_dir / LEDGER_NAME)
    rng = random.Random(args.seed)
    picks: list[Pick] = []
    for path, size in ordered:
        if len(picks) == streams:
            break
        measured, source = resolve_bitrate(
            path, flag_bps=flag_bps, mode=args.bitrate_source, probe=probe
        )
        bitrate = measured * args.bitrate_scale
        window = window_bytes(args.duration, bitrate) + play.lead_bytes_for(bitrate)
        reservation = ledger.reserve(path, size, window, rng, run_id)
        if reservation is None:
            if args.files:
                raise ConfigError(
                    f"no cold range left in the ledger for {path}; "
                    f"`ledger reset --out {out_dir}` backs it up and starts again"
                )
            continue  # no room left in this file: fall to the next candidate
        picks.append(
            Pick(
                path=path,
                size=size,
                bitrate_bps=bitrate,
                bitrate_source=source,
                start_offset=reservation.start,
                window=reservation.length,
                room_left=ledger.room_bytes(path, size),
                window_cut=reservation.cut,
            )
        )
    if len(picks) < streams:
        raise DiscoveryError(
            f"only {len(picks)} of {streams} releases have a cold range left in the ledger; "
            f"`ledger show --out {out_dir}` shows the room, `ledger reset` backs it up and resets"
        )
    if discovery is not None:
        discovery["selected"] = len(picks)

    readers: list[Reader] = []
    if commit:
        readers = _open_readers([pick.path for pick in picks])
        try:
            ledger.save()  # before any read: a run that dies mid-way still leaves its ranges
        except BaseException:
            for reader in readers:
                reader.close()
            raise

    sources = sorted({pick.bitrate_source for pick in picks})
    config: dict[str, Any] = {
        "streams": len(picks),
        "duration_s": args.duration,
        "chunk_bytes": chunk,
        "buffer_ahead_s": buffer_ahead,
        "startup_s": startup,
        "resume_s": resume,
        "seek": args.seek,
        "seed": args.seed,
        "bitrate_mbps": args.bitrate_mbps,
        "bitrate_scale": args.bitrate_scale,
        "bitrate_bps": base_bps,
        "bitrate_mode": args.bitrate_source,
        "bitrate_source": "+".join(sources),
        "stagger_s": stagger,
        "metrics_interval_s": metrics_interval,
        "mount": str(mount),
        "out": str(out_dir),
        "ledger": str(out_dir / LEDGER_NAME),
        "api": args.api or None,
        "catalogue_cache": cache_status,
    }
    environment: dict[str, Any] = {
        "node": os.environ.get("NODE_NAME"),
        "pod": os.environ.get("POD_NAME"),
        "image": os.environ.get("BENCH_IMAGE"),
        "nzbvfs_image": os.environ.get("NZBVFS_IMAGE"),
        "mount": str(mount),
        "fstype": mount_fstype(mount),
    }
    return Prepared(
        picks=picks,
        play=play,
        config=config,
        environment=environment,
        discovery=discovery,
        run_id=run_id,
        out_dir=out_dir,
        stagger_s=stagger,
        metrics_interval_s=metrics_interval,
        health_before=health_before,
        monitor=monitor,
        readers=readers,
        ledger=ledger,
    )


def _open_readers(paths: Sequence[str]) -> list[Reader]:
    readers: list[Reader] = []
    try:
        for path in paths:
            if not Path(path).is_file():
                raise ConfigError(f"{path} is not a regular file")
            try:
                reader = FileReader(path)
            except OSError as exc:
                raise ConfigError(f"cannot open {path}: {exc.strerror or exc}") from exc
            readers.append(reader)
            if reader.size <= 0:
                raise ConfigError(f"{path} is empty")
    except ConfigError:
        for reader in readers:
            reader.close()
        raise
    return readers


def mount_fstype(mount: Path, mountinfo: str = "/proc/self/mountinfo") -> str | None:
    """The filesystem type mounted at `mount`, from mountinfo; None when it is not found."""
    target = str(mount.resolve())
    try:
        lines = Path(mountinfo).read_text(encoding="utf-8").splitlines()
    except OSError:
        return None
    found: str | None = None
    for line in lines:
        head, _, tail = line.partition(" - ")
        fields = head.split()
        tail_fields = tail.split()
        if len(fields) >= 5 and fields[4] == target and tail_fields:
            found = tail_fields[0]
    return found


def format_plan(prepared: Prepared) -> str:
    """The plan: one row per stream, then the total reserved window in GB."""
    discovery = prepared.discovery or {}
    if discovery.get("source") == "catalogue":
        head = (
            f"releases: {discovery['candidates']} in the catalogue ({discovery['cache']}), "
            f"{len(prepared.picks)} picked by seed {discovery['seed']}"
        )
    else:
        head = f"releases: {len(prepared.picks)} from --files"
    rows = [
        ("stream", "bitrate_Mbps", "source", "start_offset", "window_GB", "room_left_GB", "file")
    ]
    for index, pick in enumerate(prepared.picks):
        rows.append(
            (
                str(index),
                f"{pick.bitrate_bps * 8 / MEGABIT:.2f}",
                pick.bitrate_source,
                f"{pick.start_offset:,}",
                f"{pick.window / 1e9:.3f}",
                f"{pick.room_left / 1e9:.3f}",
                Path(pick.path).name,
            )
        )
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    lines = [head]
    lines.extend(
        "  ".join(cell.ljust(w) for cell, w in zip(row, widths, strict=True)) for row in rows
    )
    total = sum(pick.window for pick in prepared.picks)
    lines.append(
        f"estimate: {total / 1e9:.2f} GB reserved across {len(prepared.picks)} streams "
        "(duration x bitrate x 1.1 + 64 MiB each); prefetch and amplification come on top"
    )
    return "\n".join(line.rstrip() for line in lines)


# ----- signals ------------------------------------------------------------------


def _install_stop_handlers(runner: Runner) -> dict[int, Any]:
    if threading.current_thread() is not threading.main_thread():
        return {}
    previous: dict[int, Any] = {}
    for signum in (signal.SIGTERM, signal.SIGINT):
        previous[signum] = signal.signal(signum, lambda _sig, _frame: runner.request_stop("signal"))
    return previous


def _restore_handlers(previous: dict[int, Any]) -> None:
    for signum, handler in previous.items():
        signal.signal(signum, handler)


# ----- commands -----------------------------------------------------------------


def _config_error(exc: ValueError) -> int:
    print(f"nzbvfs-bench: config error: {exc}", file=sys.stderr)
    return EXIT_CONFIG


def _cmd_sequential(args: argparse.Namespace) -> int:
    """`run --pattern sequential-unpaced`: one file, read back to back, then timed seeks.

    It takes no ledger and no ffprobe: the caller names the range with --offset, and the
    default is a seeded offset. Pick a range nothing has read yet, or the numbers are warm.
    """
    out_dir = Path(args.out)
    mount = Path(args.mount)
    try:
        check_out_dir(out_dir, mount)
        if not args.files or len(args.files) != 1:
            raise ConfigError("--pattern sequential-unpaced needs exactly one --files PATH")
        path, size = _explicit_sizes(args.files)[0]
        block = parse_size(args.chunk)
        check_block(block)
        span = parse_size(args.span)
        if args.seeks < 0:
            raise ConfigError("--seeks must be zero or more")
    except ValueError as exc:
        return _config_error(exc)
    reader = FileReader(path)
    try:
        if args.offset:
            offset = parse_size(args.offset)
        else:  # seeded and block-aligned, so the same seed picks the same range
            top = max(0, size - span)
            offset = random.Random(args.seed).randrange(0, top + 1) if top else 0
            offset -= offset % block
        result = run_sequential(
            reader, offset=offset, span=span, block_bytes=block, seeks=args.seeks, seed=args.seed
        )
    except ValueError as exc:
        return _config_error(exc)
    except OSError as exc:
        print(f"nzbvfs-bench: read failed on {path}: {exc}", file=sys.stderr)
        return 1
    finally:
        reader.close()
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    out_dir.mkdir(parents=True, exist_ok=True)
    report_path = out_dir / f"sequential-{stamp}.json"
    summary = result.as_dict()
    write_report(report_path, {"file": path, "file_bytes": size, "mount": str(mount), **summary})
    print(f"report: {report_path}")
    print(format_sequential(summary))
    return 0


def format_sequential(summary: dict[str, Any]) -> str:
    def ms(value: float | None) -> str:
        return "n/a" if value is None else f"{value * 1000:.1f} ms"

    rate = summary["mb_per_s"]
    rate_text = "n/a" if rate is None else f"{rate:.2f} MB/s"
    read, seek = summary["read_s"], summary["seek_ttfb_s"]
    return "\n".join(
        [
            f"sequential-unpaced: {summary['bytes_read']} bytes from {summary['offset']} in "
            f"{summary['block_bytes']}-byte reads, {summary['elapsed_s']:.2f} s, {rate_text}",
            f"  read      p50 {ms(read['p50'])}  p95 {ms(read['p95'])}  ({summary['reads']} reads)",
            f"  seek ttfb p50 {ms(seek['p50'])}  p95 {ms(seek['p95'])}  "
            f"({summary['seeks']} seeks, first {SEEK_READ_BYTES // 1024} KiB of each)",
        ]
    )


def _cmd_run(args: argparse.Namespace) -> int:
    if args.pattern == SEQUENTIAL_UNPACED:
        return _cmd_sequential(args)
    out_dir = Path(args.out)
    mount = Path(args.mount)
    try:
        check_out_dir(out_dir, mount)  # before the lock file is created: never write into the mount
    except ValueError as exc:
        return _config_error(exc)
    with ExitStack() as stack:
        try:
            stack.enter_context(ledger_lock(out_dir / LOCK_NAME))
            prepared = prepare(args, commit=True)
        except ValueError as exc:
            return _config_error(exc)
        stack.callback(lambda: [reader.close() for reader in prepared.readers])
        runner = Runner(prepared.spec())
        previous = _install_stop_handlers(runner)
        try:
            outcome = runner.run()
        finally:
            _restore_handlers(previous)
    print(f"report: {outcome.report_path}")
    print(summary_table(outcome.report))
    print(delimited_block(outcome.report))
    return outcome.exit_code


def _cmd_plan(args: argparse.Namespace) -> int:
    try:
        prepared = prepare(args, commit=False)
    except ValueError as exc:
        return _config_error(exc)
    print(format_plan(prepared))
    return 0


def _cmd_list(args: argparse.Namespace) -> int:
    try:
        catalogue = load_catalogue(
            Path(args.out) / CATALOGUE_NAME,
            Path(args.mount),
            refresh=args.refresh,
            roots=parse_roots(args.roots),
        )
    except ValueError as exc:
        return _config_error(exc)
    print(
        f"{len(catalogue.candidates)} releases under {args.mount} "
        f"(catalogue {catalogue.status}: {catalogue.cache_path})"
    )
    for candidate in catalogue.candidates:
        print(f"{candidate.size / 1e9:8.2f} GB  {candidate.release}  {candidate.path}")
    return 0


def _cmd_ledger(args: argparse.Namespace) -> int:
    """`ledger show|backup|prune|reset`. Every change backs the ledger up first (WI-4446).

    The write actions take the ledger lock, so they refuse while a run holds it.
    """
    out_dir = Path(args.out)
    path = out_dir / LEDGER_NAME
    action = args.ledger_action
    try:
        if action == "show":
            if not path.is_file():
                print(f"no ledger at {path}: no cold range has been reserved yet")
                return 0
            ledger = Ledger.load(path)
            summary = ledger.summary()
            print(f"ledger {path}")
            print(
                f"  files {summary['files']}  reserved windows {summary['reserved']} "
                f"({summary['reserved_bytes'] / 1e9:.2f} GB)  read ranges {summary['read']} "
                f"({summary['read_bytes'] / 1e9:.2f} GB)"
            )
            return 0
        with ledger_lock(out_dir / LOCK_NAME):
            if not path.is_file():
                print(f"no ledger at {path}; nothing to {action}")
                return 0
            # backup and a full reset copy or replace the raw file, so they also work on a
            # ledger that no longer parses: that is the case the reset is for.
            if action == "backup":
                print(f"backed up {path} to {backup_ledger(path)}")
                return 0
            if action == "prune":
                ledger = Ledger.load(path)
                missing = [name for name in ledger.files() if not os.path.isfile(name)]
                if not missing:
                    print("nothing to prune: every file in the ledger is on disk")
                    return 0
                backup = backup_ledger(path)
                dropped = ledger.prune(lambda name, _size: os.path.isfile(name))
                ledger.save()
                print(f"backed up {path} to {backup}")
                print(f"pruned {len(dropped)} file(s) no longer on disk")
                return 0
            # reset
            if args.files:  # one file needs a readable ledger
                ledger = Ledger.load(path)
                backup = backup_ledger(path)
                dropped = 0
                for name in args.files:
                    if ledger.drop(name):
                        dropped += 1
                    else:
                        print(f"not in the ledger: {name}")
                ledger.save()
                print(f"backed up {path} to {backup}")
                print(f"reset {dropped} file(s); the next run starts cold ranges again")
                return 0
            backup = backup_ledger(path)
            Ledger(path).save()  # an empty ledger replaces the old one, readable or not
            print(f"backed up {path} to {backup}")
            print("reset the ledger; the next run starts cold ranges again")
            return 0
    except ValueError as exc:
        return _config_error(exc)


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "run":
        return _cmd_run(args)
    if args.command == "ledger":
        return _cmd_ledger(args)
    if args.command == "plan":
        return _cmd_plan(args)
    return _cmd_list(args)
