"""Command line for ``nzbvfs-bench`` (design section 3.1; only ``run`` exists in B1).

Exit codes: 0 pass, 1 an underrun or a failed stream, 2 configuration error,
3 aborted (deadline, SIGTERM or SIGINT, or the mount was lost).
"""

from __future__ import annotations

import argparse
import os
import re
import signal
import sys
import threading
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from nzbvfs_bench import __version__
from nzbvfs_bench.player import SEEK_KINDS, PlayConfig
from nzbvfs_bench.reader import FileReader, Reader
from nzbvfs_bench.report import delimited_block, summary_table
from nzbvfs_bench.runner import EXIT_CONFIG, Runner, RunSpec
from nzbvfs_bench.safety import check_chunk, check_out_dir, harness_deadline_s

ENV_PREFIX = "NZBVFS_BENCH_"
MEGABIT = 10**6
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
    """A bad command-line value (exit code 2)."""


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


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="nzbvfs-bench", description="Simulated-player playback benchmark for nzbvfs."
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="play one stream per file and write a report")
    run.add_argument(
        "--files", nargs="+", required=True, metavar="PATH", help="files to play, one stream each"
    )
    run.add_argument("--mount", default=_env("MOUNT", "/mnt/nzbvfs"), help="the FUSE mount")
    run.add_argument(
        "--bitrate-mbps",
        type=float,
        default=float(_env("BITRATE_MBPS", "20")),
        help="content bitrate per stream, in Mbit/s",
    )
    run.add_argument(
        "--bitrate-scale",
        type=float,
        default=float(_env("BITRATE_SCALE", "1.0")),
        help="multiplier on the bitrate, to measure headroom",
    )
    run.add_argument(
        "--duration",
        type=float,
        default=float(_env("DURATION", "300")),
        help="seconds each stream plays",
    )
    run.add_argument("--seed", type=int, default=int(_env("SEED", "0")))
    run.add_argument("--chunk", default=_env("CHUNK", "1MiB"), help="read size, at most 16MiB")
    run.add_argument(
        "--buffer-ahead", default=_env("BUFFER_AHEAD", "30s"), help="buffer kept ahead of play"
    )
    run.add_argument("--startup", default=_env("STARTUP", "4s"), help="startup burst")
    run.add_argument(
        "--resume", default=_env("RESUME", "2s"), help="buffer to resume after a stall"
    )
    run.add_argument("--seek", choices=SEEK_KINDS, default=_env("SEEK", "none"))
    run.add_argument("--stagger", default=_env("STAGGER", "1s"), help="delay between stream starts")
    run.add_argument(
        "--out", default=_env("OUT", "nzbvfs-bench-out"), help="output directory, not under --mount"
    )
    return parser


def build_spec(args: argparse.Namespace) -> RunSpec:
    """Validate the arguments and open the files. Raises ConfigError or SafetyError (ValueError)."""
    if args.bitrate_mbps <= 0:
        raise ConfigError("--bitrate-mbps must be positive")
    if args.bitrate_scale <= 0:
        raise ConfigError("--bitrate-scale must be positive")
    if args.duration <= 0:
        raise ConfigError("--duration must be positive")
    chunk = parse_size(args.chunk)
    check_chunk(chunk)
    buffer_ahead = parse_seconds(args.buffer_ahead)
    startup = parse_seconds(args.startup)
    resume = parse_seconds(args.resume)
    stagger = parse_seconds(args.stagger)
    if stagger < 0:
        raise ConfigError("--stagger must not be negative")
    bitrate_bps = args.bitrate_mbps * MEGABIT / 8 * args.bitrate_scale
    play = PlayConfig(
        bitrate_bps=bitrate_bps,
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
    readers = _open_readers(args.files)
    config: dict[str, Any] = {
        "streams": len(args.files),
        "duration_s": args.duration,
        "chunk_bytes": chunk,
        "buffer_ahead_s": buffer_ahead,
        "startup_s": startup,
        "resume_s": resume,
        "seek": args.seek,
        "seed": args.seed,
        "bitrate_mbps": args.bitrate_mbps,
        "bitrate_scale": args.bitrate_scale,
        "bitrate_bps": bitrate_bps,
        "bitrate_source": "flag",
        "stagger_s": stagger,
        "mount": str(mount),
        "out": str(out_dir),
    }
    environment: dict[str, Any] = {
        "node": os.environ.get("NODE_NAME"),
        "pod": os.environ.get("POD_NAME"),
        "image": os.environ.get("BENCH_IMAGE"),
        "nzbvfs_image": os.environ.get("NZBVFS_IMAGE"),
        "mount": str(mount),
        "fstype": mount_fstype(mount),
    }
    return RunSpec(
        readers=readers,
        paths=list(args.files),
        play=play,
        out_dir=out_dir,
        budget_s=harness_deadline_s(args.duration),
        stagger_s=stagger,
        config=config,
        environment=environment,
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


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        spec = build_spec(args)
    except ValueError as exc:  # ConfigError and SafetyError are both ValueErrors
        print(f"nzbvfs-bench: config error: {exc}", file=sys.stderr)
        return EXIT_CONFIG
    try:
        runner = Runner(spec)
        previous = _install_stop_handlers(runner)
        try:
            outcome = runner.run()
        finally:
            _restore_handlers(previous)
    finally:
        for reader in spec.readers:
            reader.close()
    print(f"report: {outcome.report_path}")
    print(summary_table(outcome.report))
    print(delimited_block(outcome.report))
    return outcome.exit_code
