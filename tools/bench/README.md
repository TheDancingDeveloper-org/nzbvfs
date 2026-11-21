# nzbvfs-bench

A simulated-player benchmark for the nzbvfs FUSE mount. It plays N streams, one
per file, the way a media player would: a startup burst, then a buffer topped up
at the file's bitrate, with optional seeks. A stream passes when it never runs
out of buffer. The design is WI-4429 (sections 3.2, 3.7, 3.8, 3.10).

This is B1: the core player, the runner, the report and the CI tests. Release
discovery, ffprobe bitrates, the cold-offset ledger, and the `/health` and
`/metrics` scrape are B2. Their report fields are written as `null` for now.

## Usage

```sh
python -m nzbvfs_bench run --files /mnt/nzbvfs/library/a.mkv /mnt/nzbvfs/library/b.mkv \
  --bitrate-mbps 20 --duration 300 --seek none --out /out
```

One stream starts per file, `--stagger` seconds after the previous one. Each
option also reads a `NZBVFS_BENCH_*` environment variable (for example
`NZBVFS_BENCH_DURATION`, `NZBVFS_BENCH_OUT`, `NZBVFS_BENCH_MOUNT`); the flag wins.

| Option | Default | Meaning |
|---|---|---|
| `--files PATH...` | required | One stream per file |
| `--bitrate-mbps` | 20 | Content bitrate, Mbit/s |
| `--bitrate-scale` | 1.0 | Multiplier on the bitrate, to measure headroom |
| `--duration` | 300 | Seconds each stream plays |
| `--chunk` | 1MiB | Read size; at most 16MiB |
| `--buffer-ahead` | 30s | Buffer kept ahead of playback |
| `--startup` | 4s | Startup burst |
| `--resume` | 2s | Buffer needed to resume after a stall |
| `--seek` | none | `none`, `scrub` (2 or 3 seeded jumps) or `back` (30 s back, once) |
| `--stagger` | 1s | Delay between stream starts |
| `--seed` | 0 | Seeds the seek targets |
| `--out` | nzbvfs-bench-out | Output directory; must not be under `--mount` |
| `--mount` | /mnt/nzbvfs | The mount under test (used by the `--out` guard) |

## Output

Each run writes `<out>/runs/<run-id>/`:

- `report.json`: report v1 (`schema`, `schema_version`, `run`, `config`,
  `environment`, `aggregate`, `streams`, plus `discovery`, `health` and
  `metrics`, which are null in B1).
- `streams.jsonl`: a snapshot of every stream, written every 10 s and at the end.

The run also prints the summary table, then the report between
`----- BEGIN NZBVFS-BENCH REPORT -----` and `----- END -----`, so the pod log
carries the full result.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Every stream passed: no underrun, no failed read sequence |
| 1 | At least one stream had an underrun, or failed (for example, startup never completed, or five reads failed in a row) |
| 2 | Bad configuration or an unreadable file, or `--out` under the mount |
| 3 | Aborted: the harness deadline, SIGTERM or SIGINT, or the mount was lost (ENOTCONN). The report is still written, marked partial |

The harness deadline is the stream duration plus 120 s.

## Model

- One thread per stream. Reads are blocking `os.pread` of `--chunk` bytes, one
  read in flight.
- `buffered = fetched - played`, in seconds of content. Playback advances only
  while the stream is playing.
- Startup: read until `--startup` is buffered. TTFB is the first read's latency.
- Steady: read while the buffer is under `--buffer-ahead`; otherwise sleep until
  it drains to that level.
- Underruns are exact. A stall begins at the start time of the read, plus the
  buffer that read started with (the moment the buffer runs out). It ends when a
  read brings the buffer back to `--resume`. The report records each stall (`at_s`, `duration_s`).
  Accounting holds exactly: `played_s + underrun_s` equals the time after startup.
- Errors: EAGAIN is retried once. EIO and other errnos count, and that chunk is
  skipped (its bytes never reach the buffer). Five failed reads in a row fail the
  stream. ENOTCONN aborts the run with exit code 3.
- Seeks are user actions. A seek discards the buffer and measures startup again;
  the seek latency is recorded.
- Reads wrap to a random unread chunk at end of file.

## Safety

- Files are opened `O_RDONLY`. The mount may be read; nothing is written to it.
- `--out` may not equal or sit under `--mount`.
- Every run has a wall-clock deadline (duration plus 120 s).
- Chunks are capped at 16 MiB, because nzbvfs refuses larger FUSE requests.

## Not in B1

- Release discovery, catalogue cache, and the seeded cold-offset ledger (B2).
- ffprobe bitrate (`bitrate_source` is always `flag`), `/health` and `/metrics` (B2).
- `--direct` (O_DIRECT). Plex reads buffered, and the default is buffered.
- The container image and the k3s Job (B3).

## Tests

```sh
ruff check tools/bench
ruff format --check tools/bench
pytest tools/bench
```

The player tests run on a virtual clock. Their assertions are about outcomes
(underrun times, errno counts, seek targets), not timing. The real-time tests
(T6) use 12 sparse files, read through a paced reader. They wait on events set
by the code under test, never on fixed sleeps.

The library has no third-party dependencies. It requires Python 3.12 or later.
